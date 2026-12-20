package local

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func TestRemoteExcludesHostInterfaces(t *testing.T) {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range addrs {
		if network, ok := a.(*net.IPNet); ok && Remote(net.JoinHostPort(network.IP.String(), "8081")) {
			t.Fatalf("local address treated as remote: %s", a)
		}
	}
	if !Remote("192.0.2.15:8081") {
		t.Fatal("remote unicast address rejected")
	}
}

func TestLocalScheme(t *testing.T) {
	if Base("shm://worker-1") != "shm://worker-1" {
		t.Fatal("rewrote shared memory address")
	}
	for _, bad := range []string{"shm://..", "shm://a/b", "shm://a:8081", "shm://a?x"} {
		if Valid(bad) {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestCancelledBeforeIPC(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, err := http.NewRequestWithContext(ctx, "GET", "shm://unavailable/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewTransport(nil).RoundTrip(req); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
}

func TestRejectCredentialsOnPlaintextTransport(t *testing.T) {
	req, err := http.NewRequest("POST", "http://192.0.2.1:8081/invoke/inc", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer data")
	// No backend transport. A refusal must happen before any network access.
	if _, err := NewTransport(nil).RoundTrip(req); err == nil {
		t.Fatal("sent credentials in plaintext")
	}
}

// Each worker can hold at most one handle. Seed the pool with one token per
// worker so that neither connecting nor closing a native client is necessary.
func TestExclusiveClientCheckout(t *testing.T) {
	const workers = idleClientsPerEndpoint
	pool := NewTransport(nil)
	tokens := make([]atomic.Bool, workers)
	for i := range tokens {
		pool.put("test", unsafe.Pointer(&tokens[i]))
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 5000 {
				ptr, reused := pool.acquire("test")
				if !reused || ptr == nil {
					t.Error("lost a pooled client")
					return
				}
				busy := (*atomic.Bool)(ptr)
				if !busy.CompareAndSwap(false, true) {
					t.Error("client checked out concurrently")
					return
				}
				busy.Store(false)
				pool.put("test", ptr)
			}
		}()
	}
	close(start)
	wg.Wait()
	seen := make(map[unsafe.Pointer]bool)
	for _, ptr := range pool.idle["test"].clients {
		seen[ptr] = true
	}
	for i := range tokens {
		if !seen[unsafe.Pointer(&tokens[i])] {
			t.Fatal("duplicate or lost client handle")
		}
	}
}

func TestBurstReuseAndEndpointChurn(t *testing.T) {
	tr := NewTransport(nil)
	tokens := make([]int, 8+maxIdleEndpoints)
	for i := range 8 {
		if tr.cache("busy", unsafe.Pointer(&tokens[i])) != nil {
			t.Fatal("discarded part of an eight-call burst")
		}
	}
	for i := range maxIdleEndpoints - 1 {
		if tr.cache(fmt.Sprint(i), unsafe.Pointer(&tokens[i+8])) != nil {
			t.Fatal("early eviction")
		}
	}
	// A recently used endpoint survives. Eviction cannot close an active handle.
	active, _ := tr.acquire("busy")
	other, _ := tr.acquire("busy")
	tr.put("busy", other)
	old := tr.cache("new", unsafe.Pointer(&tokens[len(tokens)-1]))
	if old == nil || len(old.clients) != 1 || old.clients[0] != unsafe.Pointer(&tokens[8]) ||
		len(tr.idle) != maxIdleEndpoints || tr.idle["0"] != nil {
		t.Fatal("wrong endpoint evicted")
	}
	tr.put("busy", active)
	for i := 7; i >= 0; i-- {
		ptr, reused := tr.acquire("busy")
		if !reused || ptr != unsafe.Pointer(&tokens[i]) {
			t.Fatal("lost or reordered idle handle")
		}
	}
}

func TestFrameCheckoutIsExclusiveAcrossOverflowAndGC(t *testing.T) {
	held := make(map[*frameBuffer]bool)
	for range idleClientsPerEndpoint * 2 {
		buf := borrowFrame()
		if held[buf] {
			t.Fatal("buffer reused while still checked out")
		}
		held[buf] = true
	}
	for buf := range held {
		returnFrame(buf)
	}
	runtime.GC()
	runtime.GC()
	if len(readyBuffers) != idleClientsPerEndpoint {
		t.Fatal("unexpected retained buffer count", len(readyBuffers))
	}
	var wg sync.WaitGroup
	for i := range idleClientsPerEndpoint * 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				buf := borrowFrame()
				buf[0], buf[len(buf)-1] = byte(i), byte(i)
				if buf[0] != buf[len(buf)-1] {
					t.Error("overlapping frame writes")
				}
				returnFrame(buf)
			}
		}()
	}
	wg.Wait()
}
