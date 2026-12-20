package main

import (
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"
)

type periodicLease struct {
	holder    string
	epoch     uint64
	expiresAt time.Time
}

const maxPeriodicLeases = 64

const defaultPeriodicMS = 5000

// Periodic ownership has its own lock. Neither a renewal nor a lease scrape
// needs to serialize with on-demand placement.
type periodicCoordinator struct {
	mu         sync.Mutex
	leases     map[string]periodicLease
	epoch      uint64
	grantAfter time.Time
	maxTTLMS   int64
}

func newPeriodicCoordinator(now time.Time, graceMS int) *periodicCoordinator {
	// After a restart there is no history of earlier grants. Wait at least
	// as long as any lease the same configuration could have issued.
	window := max(defaultPeriodicMS, graceMS)
	return &periodicCoordinator{
		grantAfter: now.Add(time.Duration(window) * time.Millisecond),
		maxTTLMS:   int64(window),
		leases:     make(map[string]periodicLease),
	}
}

func registerPeriodic(mux *http.ServeMux, graceMS int) {
	s := newPeriodicCoordinator(time.Now(), graceMS)
	mux.HandleFunc("GET /leases", s.listLeases)
	mux.HandleFunc("POST /leases/{name}", s.handleLease)
}

// Caller holds mu. Epochs order grants only within this coordinator process.
func (s *periodicCoordinator) acquireLeaseAt(name, holder string, ttl time.Duration, now time.Time) (periodicLease, bool, bool) {
	if now.Before(s.grantAfter) {
		return periodicLease{expiresAt: s.grantAfter}, false, false
	}
	cur, exists := s.leases[name]
	if exists && now.Before(cur.expiresAt) {
		if cur.holder != holder {
			return cur, false, false
		}
		// A shorter renewal cannot revoke an already granted interval.
		if expiry := now.Add(ttl); expiry.After(cur.expiresAt) {
			cur.expiresAt = expiry
			s.leases[name] = cur
		}
		return cur, true, false
	}
	if !exists && len(s.leases) >= maxPeriodicLeases {
		for k, v := range s.leases {
			if !now.Before(v.expiresAt) {
				delete(s.leases, k)
			}
		}
		if len(s.leases) >= maxPeriodicLeases {
			return periodicLease{}, false, true
		}
	}
	s.epoch++
	lease := periodicLease{holder: holder, epoch: s.epoch, expiresAt: now.Add(ttl)}
	s.leases[name] = lease
	return lease, true, false
}

func (s *periodicCoordinator) handleLease(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !validName.MatchString(name) || name == "." || name == ".." {
		http.Error(w, "invalid lease name", 400)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
	if err != nil {
		http.Error(w, "invalid or oversized request", 400)
		return
	}
	var req struct {
		Holder string `json:"holder"`
		TTLMS  int64  `json:"ttl_ms"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid json", 400)
		return
	}
	if !validName.MatchString(req.Holder) || req.Holder == "." || req.Holder == ".." {
		http.Error(w, "invalid holder name", 400)
		return
	}
	ttlMS := req.TTLMS
	if ttlMS == 0 {
		ttlMS = defaultPeriodicMS
	}
	if ttlMS < 500 || ttlMS > s.maxTTLMS {
		http.Error(w, "ttl_ms must be at least 500 and fit the coordinator restart window", 400)
		return
	}
	s.mu.Lock()
	now := time.Now()
	lease, granted, full := s.acquireLeaseAt(name, req.Holder, time.Duration(ttlMS)*time.Millisecond, now)
	s.mu.Unlock()
	if full {
		http.Error(w, "lease limit reached (64)", 409)
		return
	}
	respTTL := ttlMS
	w.Header().Set("Content-Type", "application/json")
	if !granted {
		w.WriteHeader(http.StatusConflict)
		respTTL = max(int64(0), lease.expiresAt.Sub(now).Milliseconds())
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"name":    name,
		"holder":  lease.holder,
		"epoch":   lease.epoch,
		"granted": granted,
		"ttl_ms":  respTTL,
	})
}

func (s *periodicCoordinator) listLeases(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	now := time.Now()
	out := make([]map[string]any, 0, len(s.leases))
	for name, l := range s.leases {
		out = append(out, map[string]any{
			"name":    name,
			"holder":  l.holder,
			"epoch":   l.epoch,
			"expired": !now.Before(l.expiresAt),
		})
	}
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
