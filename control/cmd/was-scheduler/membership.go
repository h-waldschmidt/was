package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"was/control/internal/local"
)

// This covers new routing through this scheduler, not work already admitted
// on a direct connection. Worker shutdown still has to drain admitted calls.
type drainStatus struct {
	Draining       bool  `json:"draining"`
	Active         int   `json:"active"`
	LeaseWaitMS    int64 `json:"lease_wait_ms"`
	RoutingDrained bool  `json:"routing_drained"`
}

func (s *scheduler) drainStatus(n *node, now time.Time) drainStatus {
	wait := max(time.Duration(0), n.leaseUntil.Sub(now), s.restartUntil.Sub(now))
	return drainStatus{
		Draining: n.draining, Active: n.active,
		LeaseWaitMS:    (wait + time.Millisecond - 1).Milliseconds(),
		RoutingDrained: n.draining && n.active == 0 && wait == 0,
	}
}

func (s *scheduler) listNodes(w http.ResponseWriter, _ *http.Request) {
	type snapshot struct {
		drainStatus
		Address    string       `json:"address"`
		Capacity   int          `json:"capacity"`
		InCooldown bool         `json:"in_cooldown"`
		Dynamic    bool         `json:"dynamic"`
		Stale      bool         `json:"stale"`
		Functions  functionList `json:"functions,omitzero"`
		Builds     buildList    `json:"builds,omitzero"`
	}
	// Registration replaces immutable inventories. Capture only the slice
	// header under the placement lock and encode after releasing the lock.
	s.mu.Lock()
	now := time.Now()
	out := make([]snapshot, len(s.nodes))
	for i, n := range s.nodes {
		out[i] = snapshot{
			Address: n.Address, Capacity: n.Capacity, drainStatus: s.drainStatus(n, now),
			InCooldown: now.Before(n.retryAt), Dynamic: n.dynamic,
			Stale: s.isExpired(n, now), Functions: n.Functions, Builds: n.Builds,
		}
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func canonicalAddr(addr string) (string, bool) {
	if local.Valid(addr) {
		return addr, true
	}
	if !local.Remote(addr) {
		return "", false
	}
	prefix := ""
	raw := addr
	if strings.HasPrefix(addr, "https://") {
		prefix = "https://"
		raw = strings.TrimPrefix(addr, "https://")
	}
	ap, err := netip.ParseAddrPort(raw)
	if err != nil {
		return "", false
	}
	return prefix + ap.String(), true
}

func (s *scheduler) registerNode(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRegistrationBytes))
	if err != nil {
		http.Error(w, "invalid or oversized request", 400)
		return
	}
	var req struct {
		inventory
		Address  string `json:"address"`
		Capacity int    `json:"capacity"`
	}
	if err := json.Unmarshal(body, &req); err != nil || !req.valid() {
		http.Error(w, "invalid registration", 400)
		return
	}
	canon, ok := canonicalAddr(req.Address)
	if !ok || (s.listen != "" && canon == s.listen) {
		http.Error(w, "expected shm://NAME or remote IP:port (not self)", 400)
		return
	}
	if req.Capacity < 1 || req.Capacity > 4096 || (local.Valid(canon) && req.Capacity > 32) {
		http.Error(w, "invalid capacity", 400)
		return
	}
	s.mu.Lock()
	now := time.Now()
	updated := false
	for _, n := range s.nodes {
		if strings.TrimPrefix(n.Address, "https://") == strings.TrimPrefix(canon, "https://") {
			if n.Address != canon {
				s.mu.Unlock()
				http.Error(w, "conflicting node transport", http.StatusConflict)
				return
			}
			if !n.dynamic {
				s.mu.Unlock()
				http.Error(w, "cannot modify static node", http.StatusConflict)
				return
			}
			n.Capacity = req.Capacity
			n.Functions, n.Builds = req.Functions, req.Builds
			n.lastSeen = now
			n.retryAt = time.Time{}
			updated = true
			break
		}
	}
	if !updated {
		// Retain an operator's drain across heartbeat gaps until explicitly
		// resumed or removed, even as unrelated workers register.
		kept := s.nodes[:0]
		for _, n := range s.nodes {
			if n.dynamic && !n.draining && n.active == 0 && !now.Before(n.leaseUntil) && s.isExpired(n, now) {
				continue
			}
			kept = append(kept, n)
		}
		clear(s.nodes[len(kept):])
		s.nodes = kept
		if len(s.nodes) >= maxNodes {
			s.mu.Unlock()
			http.Error(w, "node limit reached (64)", 409)
			return
		}
		s.nodes = append(s.nodes, &node{
			Address:   canon,
			Functions: req.Functions,
			Builds:    req.Builds,
			Capacity:  req.Capacity,
			lastSeen:  now,
			dynamic:   true,
		})
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"address":  canon,
		"capacity": req.Capacity,
		"status":   "registered",
	})
}

func (s *scheduler) drainNode(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		http.Error(w, "invalid or oversized request", 400)
		return
	}
	var req struct {
		Address string `json:"address"`
		Drain   *bool  `json:"drain"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid json", 400)
		return
	}
	canon, ok := canonicalAddr(req.Address)
	if !ok {
		http.Error(w, "invalid node address", 400)
		return
	}
	drain := true
	if req.Drain != nil {
		drain = *req.Drain
	}
	s.mu.Lock()
	var target *node
	for _, n := range s.nodes {
		if n.Address == canon {
			n.draining = drain
			target = n
			break
		}
	}
	var status drainStatus
	if target != nil {
		status = s.drainStatus(target, time.Now())
	}
	s.mu.Unlock()
	if target == nil {
		http.Error(w, "unknown node", 404)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Address string `json:"address"`
		drainStatus
	}{canon, status})
}

// Removing a live worker would let its next heartbeat undo the drain.
// Retire only a stopped dynamic member after its registration expires.
func (s *scheduler) removeNode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Address string `json:"address"`
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil || json.Unmarshal(body, &req) != nil {
		http.Error(w, "invalid removal request", 400)
		return
	}
	addr, ok := canonicalAddr(req.Address)
	if !ok {
		http.Error(w, "invalid node address", 400)
		return
	}
	s.mu.Lock()
	now := time.Now()
	i := slices.IndexFunc(s.nodes, func(n *node) bool { return n.Address == addr })
	status := http.StatusNotFound
	if i >= 0 {
		n := s.nodes[i]
		status = http.StatusConflict
		if n.dynamic && s.isExpired(n, now) && s.drainStatus(n, now).RoutingDrained {
			s.nodes = slices.Delete(s.nodes, i, i+1)
			status = http.StatusOK
		}
	}
	s.mu.Unlock()
	if status == http.StatusConflict {
		http.Error(w, "removal requires a drained and expired dynamic worker", status)
		return
	}
	if status != http.StatusOK {
		http.Error(w, "unknown node", status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"address": addr, "status": "removed"})
}
