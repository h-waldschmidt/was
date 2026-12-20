package main

import (
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestWorkerLifetime(t *testing.T) {
	n := &node{Address: "shm://worker", WorkerID: spiffeid.RequireFromString("spiffe://example.org/worker"), Capacity: 2}
	s := scheduler{nodes: []*node{n}, heartbeatTTL: 5 * time.Second}
	start := time.Now()
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	check := func(instance string, drain bool, second, certExpiry, code int) {
		t.Helper()
		if got := s.updateWorker("worker", instance, inventory{}, drain, &peer{session: session{id: n.WorkerID}, expires: at(certExpiry)}, at(second)); got != code {
			t.Fatalf("at %d: status %d, want %d", second, got, code)
		}
	}
	if s.reserve(start) != nil {
		t.Fatal("unregistered worker admitted")
	}
	check("first", false, 0, 20, 204)
	if s.reserve(at(1)) != n {
		t.Fatal("registered worker unavailable")
	}
	check("new", false, 2, 20, 409)
	check("first", false, 3, 7, 204)
	if !s.isExpired(n, at(7)) || s.isExpired(n, at(6)) {
		t.Fatal("renewal must stop at certificate expiry")
	}
	check("new", false, 7, 30, 204)
	check("first", true, 8, 30, 409)
	check("first", false, 9, 30, 409)
	if s.isExpired(n, at(11)) || !s.isExpired(n, at(12)) {
		t.Fatal("stale registration changed the TTL")
	}
	if n.active != 1 || n.Capacity != 2 {
		t.Fatal("replacement changed capacity or active reservations")
	}
	s.release(n, false)
	check("new", false, 13, 12, 403)
	if s.reserve(at(13)) != nil {
		t.Fatal("expired credential restored worker")
	}
}
