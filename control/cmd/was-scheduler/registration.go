package main

import (
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/spiffe/go-spiffe/v2/mtls"
)

// Keep the worker routes separate from client grants. Only this control path
// accepts a same-host TLS peer. It never accepts a backend address or capacity.
func (s *scheduler) workerControl(source mtls.Source, allowed permissions, clients http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/", clients)
	route := func(pattern string, drain bool) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			p, _ := r.Context().Value(peerKey{}).(*peer)
			if p == nil || !p.verified(r.TLS, source) || s.revoked.Load().denies(p.session) {
				http.Error(w, "worker identity required", 403)
				return
			}
			policy := allowed[p.id]
			if policy == nil || policy.worker == "" || policy.worker != r.PathValue("worker") {
				http.Error(w, "worker identity mismatch", 403)
				return
			}
			if !policy.acquire() {
				http.Error(w, "registration busy", 503)
				return
			}
			defer policy.release()
			var req struct {
				inventory
				Instance    string `json:"instance"`
				HeartbeatMS int    `json:"heartbeat_ms"`
			}
			decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRegistrationBytes))
			decoder.DisallowUnknownFields()
			if decoder.Decode(&req) != nil || decoder.Decode(new(any)) != io.EOF || !req.valid() ||
				!validName.MatchString(req.Instance) || req.Instance == "." || req.Instance == ".." ||
				req.HeartbeatMS < 500 || req.HeartbeatMS > 60000 ||
				2*time.Duration(req.HeartbeatMS)*time.Millisecond > s.heartbeatTTL {
				http.Error(w, "invalid registration or heartbeat interval", 400)
				return
			}
			code := s.updateWorker(policy.worker, req.Instance, req.inventory, drain, p, time.Now())
			if code != http.StatusNoContent {
				http.Error(w, http.StatusText(code), code)
				return
			}
			w.WriteHeader(code)
		})
	}
	route("POST /workers/{worker}/register", false)
	route("POST /workers/{worker}/drain", true)
	return mux
}

// Instance IDs fence late renewals and drains from a previous process using the
// same workload identity. A replacement waits for a drain or lease expiration.
func (s *scheduler) updateWorker(name, instance string, inv inventory, drain bool, p *peer, now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !p.expires.After(now) || s.revoked.Load().denies(p.session) {
		return http.StatusForbidden
	}
	for _, n := range s.nodes {
		if n.Address != "shm://"+name || n.WorkerID.IsZero() || n.WorkerID != p.id {
			continue
		}
		if drain {
			if n.instance != instance {
				return http.StatusConflict
			}
			n.draining = true
			return http.StatusNoContent
		}
		if n.instance == instance && n.draining {
			return http.StatusConflict
		}
		if n.instance != "" && n.instance != instance && !n.draining && !s.isExpired(n, now) {
			return http.StatusConflict
		}
		n.registration = p.session
		n.Functions, n.Builds = inv.Functions, inv.Builds
		n.instance = instance
		n.draining = false
		n.validUntil = now.Add(s.heartbeatTTL)
		if p.expires.Before(n.validUntil) {
			n.validUntil = p.expires
		}
		return http.StatusNoContent
	}
	return http.StatusForbidden
}
