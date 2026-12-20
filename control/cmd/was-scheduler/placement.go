package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"was/control/internal/artifact"
	"was/control/internal/local"
)

const defaultLeaseMS = 5000

// 32 maximum-length names and two hex digests per entry fit in 16 KiB.
const maxRegistrationBytes = 16 << 10

type buildList map[string]artifact.Build

type inventory struct {
	Functions functionList `json:"functions"`
	Builds    buildList    `json:"builds"`
}

func (i inventory) valid() bool {
	if i.Builds == nil {
		return true // name-only registration from an earlier worker
	}
	if i.Functions == nil || len(i.Functions) != len(i.Builds) {
		return false
	}
	for _, name := range i.Functions {
		b := i.Builds[name]
		if !artifact.ValidDigest(b.SHA256) || !artifact.ValidDigest(b.Contract) {
			return false
		}
	}
	return true
}

// A missing inventory is the legacy homogeneous-worker contract. An explicit
// empty list accepts no invocations. Replace the whole sorted list on renewal.
type functionList []string

func (f *functionList) UnmarshalJSON(data []byte) error {
	var names []string
	if err := json.Unmarshal(data, &names); err != nil || names == nil || len(names) > 32 {
		return errors.New("expected an array of up to 32 function names")
	}
	slices.Sort(names)
	for i, name := range names {
		if !validName.MatchString(name) || name == "." || name == ".." || (i > 0 && name == names[i-1]) {
			return errors.New("invalid or duplicate function name")
		}
	}
	*f = names
	return nil
}

func (n *node) serves(name string, pin artifact.Pin) bool {
	if pin.SHA256 != "" {
		return pin.Matches(n.Builds[name])
	}
	// Targeted administration, job and trace requests retain worker affinity
	// even when the named function has since been deleted.
	if name == "" || n.Functions == nil {
		return true
	}
	_, found := slices.BinarySearch(n.Functions, name)
	return found
}

func (s *scheduler) lifetime(n *node, now time.Time) time.Duration {
	if !n.WorkerID.IsZero() {
		return n.validUntil.Sub(now)
	}
	if !n.dynamic {
		return defaultLeaseMS * time.Millisecond
	}
	ttl := s.heartbeatTTL
	if ttl <= 0 {
		ttl = defaultHeartbeatTTL
	}
	return ttl - now.Sub(n.lastSeen)
}

func (s *scheduler) isExpired(n *node, now time.Time) bool {
	return s.lifetime(n, now) <= 0
}

type selection struct {
	function, target, exclude string
	pin                       artifact.Pin
	lease                     bool
	tried                     map[*node]int
}

// Both routes share the same eligibility check. Proxy calls reserve capacity
// under the lock. A lease rotates ties without claiming a slot.
func (s *scheduler) choose(q selection, p *peer) (*node, int64, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chooseAt(q, time.Now(), p)
}

func (s *scheduler) chooseAt(q selection, now time.Time, p *peer) (*node, int64, int) {
	if p != nil && (!now.Before(p.expires) || s.revoked.Load().denies(p.session)) {
		return nil, 0, http.StatusForbidden
	}
	var best *node
	var leaseMS int64
	var bestIdx int
	// A stale, busy or unreachable match makes absence inconclusive.
	allMissing := len(s.nodes) != 0 && q.function != ""
	remote := q.lease && s.listen != "" && !local.Valid(s.listen)
	for i := range len(s.nodes) {
		idx := i
		if q.lease {
			idx = (i + s.nextLease) % len(s.nodes)
		}
		n := s.nodes[idx]
		remaining := s.lifetime(n, now)
		if remaining <= 0 || n.draining || (remote && local.Valid(n.Address)) {
			allMissing = false
			continue
		}
		attempt := q.tried[n]
		if !n.serves(q.function, q.pin) || attempt == http.StatusNotFound {
			continue
		}
		allMissing = false
		if (q.target != "" && n.Address != q.target) || (q.exclude != "" && n.Address == q.exclude) ||
			attempt != 0 || n.active >= n.Capacity || now.Before(n.retryAt) || (q.lease && remaining < time.Millisecond) {
			continue
		}
		if best == nil || n.active*best.Capacity < best.active*n.Capacity {
			best, bestIdx = n, idx
			leaseMS = min(defaultLeaseMS, remaining.Milliseconds())
		}
	}
	// Even under registration churn, try at most one full table.
	if best == nil || len(q.tried) >= maxNodes {
		if allMissing {
			return nil, 0, http.StatusNotFound
		}
		return nil, 0, http.StatusServiceUnavailable
	}
	if q.lease {
		s.nextLease = (bestIdx + 1) % len(s.nodes)
		// Track only the latest expiry. A shorter renewal cannot release a
		// prior grant, and tracking does not grow with the number of callers.
		if expiry := now.Add(time.Duration(leaseMS) * time.Millisecond); expiry.After(best.leaseUntil) {
			best.leaseUntil = expiry
		}
	} else {
		best.active++
	}
	return best, leaseMS, http.StatusOK
}

func (s *scheduler) release(n *node, failed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n.active--
	if failed {
		n.retryAt = time.Now().Add(time.Second)
	}
}

func (s *scheduler) place(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !validName.MatchString(name) || name == "." || name == ".." {
		http.Error(w, "invalid name", 400)
		return
	}
	pin, ok := artifact.Parse(r.PathValue("build"))
	if !ok {
		http.Error(w, "invalid build selector", 400)
		return
	}
	q := selection{function: name, pin: pin, lease: true, exclude: r.URL.Query().Get("exclude")}
	n, ttl, status := s.choose(q, nil)
	if n == nil {
		w.Header().Set("Was-Admission", "rejected")
		http.Error(w, http.StatusText(status), status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"address": n.Address, "lease_ms": ttl})
}
