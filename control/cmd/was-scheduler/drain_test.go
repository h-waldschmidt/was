package main

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDrainRespectsEveryLeaseAndActiveReservation(t *testing.T) {
	start := time.Now()
	n := &node{Address: "shm://worker", Capacity: 2}
	s := scheduler{nodes: []*node{n}}
	q := selection{lease: true, function: "f"}
	_, ttl, _ := s.chooseAt(q, start, nil)
	if ttl != defaultLeaseMS {
		t.Fatal(ttl)
	}
	// Shortening membership must not erase the longer outstanding grant.
	n.dynamic = true
	n.lastSeen = start
	s.heartbeatTTL = 2 * time.Second
	_, ttl, _ = s.chooseAt(q, start.Add(time.Second), nil)
	if ttl != 1000 {
		t.Fatal(ttl)
	}
	n.draining = true
	end := start.Add(5 * time.Second)
	if d := s.drainStatus(n, end.Add(-time.Nanosecond)); d.RoutingDrained || d.LeaseWaitMS != 1 {
		t.Fatal(d)
	}
	if d := s.drainStatus(n, end); !d.RoutingDrained || d.LeaseWaitMS != 0 {
		t.Fatal(d)
	}
	n.active = 1
	if s.drainStatus(n, end).RoutingDrained {
		t.Fatal("proxy still active")
	}
	n.active = 0
	n.leaseUntil = time.Time{}
	s.restartUntil = end
	if s.drainStatus(n, start).RoutingDrained || !s.drainStatus(n, end).RoutingDrained {
		t.Fatal("lost prior scheduler placements")
	}
}

func TestRemovalRequiresExpiredQuiescentDynamicWorker(t *testing.T) {
	now := time.Now()
	n := &node{Address: "shm://stopping", Capacity: 1, dynamic: true, lastSeen: now.Add(-time.Hour), draining: true}
	s := scheduler{nodes: []*node{n}}
	remove := func(want int) {
		t.Helper()
		w := httptest.NewRecorder()
		s.removeNode(w, httptest.NewRequest("POST", "/nodes/remove", strings.NewReader(`{"address":"shm://stopping"}`)))
		if w.Code != want {
			t.Fatalf("got %d want %d", w.Code, want)
		}
	}
	register(t, &s, "shm://other", `[]`, 200)
	if len(s.nodes) != 2 || s.nodes[0] != n {
		t.Fatal("forgot drain across registration gap")
	}
	n.leaseUntil = now.Add(time.Hour)
	remove(409)
	n.leaseUntil = time.Time{}
	n.active = 1
	remove(409)
	n.active = 0
	n.dynamic = false
	remove(409)
	n.dynamic = true
	n.draining = false
	remove(409)
	n.draining = true
	register(t, &s, n.Address, `[]`, 200)
	if !n.draining {
		t.Fatal("heartbeat silently resumed routing")
	}
	remove(409)
	n.lastSeen = now.Add(-time.Hour)
	remove(200)
	remove(404)
	if len(s.nodes) != 1 || s.nodes[0].Address != "shm://other" {
		t.Fatal("removed wrong member")
	}
}
