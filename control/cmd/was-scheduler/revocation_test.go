package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestRevocationReloadFailsClosed(t *testing.T) {
	id := spiffeid.RequireFromString("spiffe://example.org/a/worker")
	proxy := spiffeid.RequireFromString("spiffe://example.org/a/proxy")
	n := &node{Address: "shm://worker", WorkerID: id, Capacity: 1}
	s := scheduler{nodes: []*node{n}, heartbeatTTL: time.Minute}
	path := filepath.Join(t.TempDir(), "policy")
	now := time.Now()
	p := &peer{session: session{id: id}, expires: now.Add(time.Hour)}
	check := func(want int) {
		t.Helper()
		if code := s.updateWorker("worker", "instance", inventory{}, false, p, now); code != want {
			t.Fatalf("renewal returned %d, want %d", code, want)
		}
	}
	check(204)
	for _, file := range []string{"relative", path, filepath.Dir(path)} {
		if s.reloadRevocations(file, proxy) == nil {
			t.Fatal("accepted invalid path")
		}
		check(403)
	}
	for _, bad := range []string{"null", "[null]", "{}", "[] []", "[", `["*"]`, `["sha256:01"]`,
		`["sha256:` + strings.Repeat("X", 64) + `"]`, strings.Repeat(" ", 1<<20) + "[]"} {
		if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
			t.Fatal(err)
		}
		if s.reloadRevocations(path, proxy) == nil {
			t.Fatal("accepted invalid file")
		}
		check(403)
		if _, _, code := s.chooseAt(selection{}, now, p); code != 403 {
			t.Fatal("admitted request during invalid policy")
		}
	}
	if err := os.WriteFile(path, []byte("[]"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0666); err != nil {
		t.Fatal(err)
	}
	if s.reloadRevocations(path, proxy) == nil {
		t.Fatal("accepted writable policy")
	}
	if err := os.Chmod(path, 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.reloadRevocations(path, proxy); err != nil {
		t.Fatal(err)
	}
	if s.reserve(now) != nil {
		t.Fatal("restored invalidated lease")
	}
	check(204)
	if s.reserve(now) != n {
		t.Fatal("valid renewal failed")
	}
}

func TestRevocationBeforeDispatch(t *testing.T) {
	p := &peer{session: session{id: spiffeid.RequireFromString("spiffe://example.org/caller")}, expires: time.Now().Add(time.Hour)}
	n := &node{Address: "shm://worker", Capacity: 1}
	s := scheduler{nodes: []*node{n}}
	// Model a request that passed authentication but has yet to finish reading its body.
	path := filepath.Join(t.TempDir(), "revoked")
	if err := os.WriteFile(path, []byte(`["spiffe://example.org/caller"]`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.reloadRevocations(path, spiffeid.ID{}); err != nil {
		t.Fatal(err)
	}
	if got, _, code := s.chooseAt(selection{}, time.Now(), p); code != 403 || got != nil || n.active != 0 {
		t.Fatal("stale authorization dispatched")
	}
}
