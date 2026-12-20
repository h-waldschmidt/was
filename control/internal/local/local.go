// Package local exchanges requests through the same iceoryx2 library as was-node.
package local

/*
#cgo LDFLAGS: ${SRCDIR}/../../../target/release/libwas_ipc.a
#cgo darwin LDFLAGS: -framework Security -framework CoreFoundation -framework SystemConfiguration
#cgo linux LDFLAGS: -ldl -lpthread -lm -lrt
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
void *was_connect(const char*);
void was_close(void*);
typedef struct {
    uint64_t send_ns, wait_ns, parked_ns;
    uint32_t parks, empty_wakes;
} was_timing;
int32_t was_exchange(void*,const void*,size_t,void*,size_t,uint64_t,was_timing*);
void *was_bind(const char*);
void *was_receive(void*,void*,size_t,size_t*);
void was_reply(void*,uint16_t,bool,const void*,size_t);
void was_stop(void);
void was_close_listener(void*);
*/
import "C"

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
	"unsafe"
)

var endpoint = regexp.MustCompile(`^shm://[a-zA-Z0-9_.-]{1,64}$`)

func Valid(s string) bool { return endpoint.MatchString(s) && s != "shm://." && s != "shm://.." }

const ifCacheTTL = 5 * time.Second

var (
	ifCacheMu  sync.RWMutex
	ifCacheAt  time.Time
	ifCacheIPs map[netip.Addr]struct{}
)

func isLocalInterface(ip netip.Addr) bool {
	ip = ip.Unmap()
	ifCacheMu.RLock()
	if !ifCacheAt.IsZero() && time.Since(ifCacheAt) < ifCacheTTL {
		_, found := ifCacheIPs[ip]
		ifCacheMu.RUnlock()
		return found
	}
	ifCacheMu.RUnlock()

	ifCacheMu.Lock()
	defer ifCacheMu.Unlock()
	if !ifCacheAt.IsZero() && time.Since(ifCacheAt) < ifCacheTTL {
		_, found := ifCacheIPs[ip]
		return found
	}
	interfaces, err := net.InterfaceAddrs()
	if err != nil {
		ifCacheAt = time.Time{}
		return true
	}
	ips := make(map[netip.Addr]struct{}, len(interfaces))
	for _, a := range interfaces {
		var raw net.IP
		switch v := a.(type) {
		case *net.IPNet:
			raw = v.IP
		case *net.IPAddr:
			raw = v.IP
		}
		if addr, ok := netip.AddrFromSlice(raw); ok {
			ips[addr.Unmap()] = struct{}{}
		}
	}
	ifCacheIPs = ips
	ifCacheAt = time.Now()
	_, found := ips[ip]
	return found
}

func Remote(s string) bool {
	s = strings.TrimPrefix(s, "https://")
	addr, err := netip.ParseAddrPort(s)
	ip := addr.Addr()
	if err != nil || addr.Port() == 0 || ip.Zone() != "" || ip.Is4In6() || !ip.IsGlobalUnicast() {
		return false
	}
	return !isLocalInterface(ip)
}

func Base(s string) string {
	if Valid(s) || strings.HasPrefix(s, "https://") {
		return s
	}
	if os.Getenv("WAS_TLS_CA") != "" || os.Getenv("WAS_TLS_CERT") != "" || os.Getenv("WAS_TLS_KEY") != "" {
		return "https://" + s
	}
	return "http://" + s
}

// NewRemoteTransport builds a tuned HTTP/1.1 transport with TLS 1.3 minimum and
// optional CA / mTLS client certs from WAS_TLS_CA, WAS_TLS_CERT, and WAS_TLS_KEY.
func NewRemoteTransport(maxIdlePerHost int) (*http.Transport, error) {
	if maxIdlePerHost < 2 {
		maxIdlePerHost = 16
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS13}
	tr := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 250 * time.Millisecond}).DialContext,
		IdleConnTimeout:     30 * time.Second,
		MaxIdleConnsPerHost: maxIdlePerHost,
		TLSClientConfig:     tlsCfg,
	}
	caPath := os.Getenv("WAS_TLS_CA")
	certPath := os.Getenv("WAS_TLS_CERT")
	keyPath := os.Getenv("WAS_TLS_KEY")
	if caPath == "" && certPath == "" && keyPath == "" {
		return tr, nil
	}
	if caPath != "" {
		pemBytes, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("read WAS_TLS_CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, errors.New("invalid PEM in WAS_TLS_CA")
		}
		tlsCfg.RootCAs = pool
	}
	if certPath != "" || keyPath != "" {
		if certPath == "" || keyPath == "" {
			return nil, errors.New("WAS_TLS_CERT and WAS_TLS_KEY must both be set")
		}
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("load client TLS keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	tr.TLSClientConfig = tlsCfg
	return tr, nil
}

const frameCapacity = (512 << 10) + 1024

type frameBuffer [frameCapacity]byte

// Keep one ordinary burst hot across garbage collections. cgo calls can
// return on a different Go processor, stranding large per-P pool entries.
// Share the bound across all endpoints. Overflow remains GC-reclaimable.
var readyBuffers = make(chan *frameBuffer, idleClientsPerEndpoint)
var extraBuffers = sync.Pool{New: func() any { return new(frameBuffer) }}

func borrowFrame() *frameBuffer {
	select {
	case buf := <-readyBuffers:
		return buf
	default:
		return extraBuffers.Get().(*frameBuffer)
	}
}

func returnFrame(buf *frameBuffer) {
	select {
	case readyBuffers <- buf:
	default:
		extraBuffers.Put(buf)
	}
}

type shmResponseWriter struct {
	header http.Header
	body   bytes.Buffer
	code   int
}

func (w *shmResponseWriter) Header() http.Header         { return w.header }
func (w *shmResponseWriter) WriteHeader(code int)        { w.code = code }
func (w *shmResponseWriter) Write(p []byte) (int, error) { return w.body.Write(p) }

// Transport pools idle IPC clients per endpoint and forwards remote requests over HTTP.
type Transport struct {
	// MeasureIPC enables per-response diagnostics. Set before the first call.
	MeasureIPC bool
	connects   ConnectStats
	remote     http.RoundTripper
	mu         sync.Mutex
	idle       map[string]*clientPool
	sequence   uint64
}

// ExchangeTiming covers the final IPC exchange, excluding handle acquisition,
// HTTP conversion and any earlier attempt with a disconnected handle.
type ExchangeTiming struct {
	SendNS, WaitNS, ParkedNS int64
	Parks, EmptyWakes        int64
}

type timingKey struct{}

// Timing is carried locally on the response request. Never accept timings
// from headers or from a remote worker.
func Timing(resp *http.Response) *ExchangeTiming {
	if resp.Request == nil {
		return nil
	}
	t, _ := resp.Request.Context().Value(timingKey{}).(*ExchangeTiming)
	return t
}

func NewTransport(remote http.RoundTripper) *Transport {
	return &Transport{remote: remote, idle: make(map[string]*clientPool)}
}

func (t *Transport) CloseIdleConnections() {
	t.mu.Lock()
	idle := t.idle
	t.idle = make(map[string]*clientPool)
	t.mu.Unlock()
	for _, pool := range idle {
		pool.close()
	}
	if c, ok := t.remote.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

func (t *Transport) acquire(name string) (unsafe.Pointer, bool) {
	t.mu.Lock()
	pool := t.idle[name]
	if pool != nil && len(pool.clients) > 0 {
		// Copy the handle while we own the backing array. A concurrent
		// put can reuse this exact slot immediately after unlock.
		n := len(pool.clients) - 1
		client := pool.clients[n]
		pool.clients[n] = nil
		pool.clients = pool.clients[:n]
		t.mu.Unlock()
		return client, true
	}
	t.mu.Unlock()
	return t.connect(name), false
}

// ConnectStats measures native attachment attempts, including stale handle recovery.
type ConnectStats struct {
	Attempts int   `json:"attempts"`
	Failures int   `json:"failures"`
	TotalNS  int64 `json:"total_ns"`
	MaxNS    int64 `json:"max_ns"`
}

// TakeConnectStats returns and clears completed attempts since the last snapshot.
func (t *Transport) TakeConnectStats() ConnectStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	stats := t.connects
	t.connects = ConnectStats{}
	return stats
}

func (t *Transport) connect(name string) unsafe.Pointer {
	id := C.CString(name)
	defer C.free(unsafe.Pointer(id))
	start := time.Now()
	client := C.was_connect(id)
	ns := time.Since(start).Nanoseconds()
	t.mu.Lock()
	t.connects.Attempts++
	if client == nil {
		t.connects.Failures++
	}
	t.connects.TotalNS += ns
	t.connects.MaxNS = max(t.connects.MaxNS, ns)
	t.mu.Unlock()
	return client
}

// Retain a burst at the default worker capacity. Also bound the number of
// endpoints: the scheduler's live set is bounded, but registrations churn.
const idleClientsPerEndpoint = 8
const maxIdleEndpoints = 64

type clientPool struct {
	clients []unsafe.Pointer
	lastUse uint64
	limit   int
}

// Preconnect attaches an entire local burst without running guest code.
// Call before issuing traffic on a fresh, single-endpoint transport.
func (t *Transport) Preconnect(addr string, count int) error {
	if !Valid(addr) || count < 1 || count > 32 {
		return errors.New("preconnect requires a local endpoint and 1..32 handles")
	}
	name := strings.TrimPrefix(addr, "shm://")
	pool := &clientPool{limit: count}
	for range count {
		client := t.connect(name)
		if client == nil {
			pool.close()
			return fmt.Errorf("cannot attach %d clients to %s", count, addr)
		}
		pool.clients = append(pool.clients, client)
	}
	t.mu.Lock()
	if len(t.idle) != 0 {
		t.mu.Unlock()
		pool.close()
		return errors.New("preconnect requires an empty transport")
	}
	t.idle[name] = pool
	t.mu.Unlock()
	return nil
}

func (p *clientPool) close() {
	for _, client := range p.clients {
		C.was_close(client)
	}
}

// Only scan on a new endpoint after the cache fills. Never close a native
// client while holding the lock shared by unrelated calls.
func (t *Transport) cache(name string, client unsafe.Pointer) *clientPool {
	t.mu.Lock()
	defer t.mu.Unlock()
	var evicted *clientPool
	pool := t.idle[name]
	if pool == nil {
		if len(t.idle) == maxIdleEndpoints {
			var oldest string
			for key, p := range t.idle {
				if evicted == nil || p.lastUse < evicted.lastUse {
					oldest, evicted = key, p
				}
			}
			delete(t.idle, oldest)
		}
		pool = &clientPool{limit: idleClientsPerEndpoint}
		t.idle[name] = pool
	}
	if len(pool.clients) == pool.limit {
		return &clientPool{clients: []unsafe.Pointer{client}}
	}
	t.sequence++
	pool.lastUse = t.sequence
	pool.clients = append(pool.clients, client)
	return evicted
}

func (t *Transport) put(name string, client unsafe.Pointer) {
	if evicted := t.cache(name, client); evicted != nil {
		evicted.close()
	}
}

func validTraceparentToken(b []byte) bool {
	if len(b) == 0 || len(b) > 128 {
		return false
	}
	for _, c := range b {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') || c == '-') {
			return false
		}
	}
	return true
}

func (t *Transport) RoundTrip(r *http.Request) (*http.Response, error) {
	name := r.URL.Host
	if r.URL.Scheme != "shm" {
		if r.URL.Scheme != "https" && r.Header.Get("Authorization") != "" {
			if r.Body != nil {
				r.Body.Close()
			}
			return nil, errors.New("refusing to send credentials without HTTPS")
		}
		return t.remote.RoundTrip(r)
	}
	if r.Body != nil {
		defer r.Body.Close()
	}
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	deadline, ok := r.Context().Deadline()
	if !ok {
		deadline = time.Now().Add(5 * time.Second)
	}
	pooled := borrowFrame()
	defer returnFrame(pooled)
	frame, err := requestFrame(r, pooled)
	if err != nil {
		return nil, err
	}
	client, reused := t.acquire(name)
	unavailable := func() error {
		return &net.OpError{Op: "dial", Net: "shm", Err: errors.New("no available server for " + name)}
	}
	if client == nil {
		return nil, unavailable()
	}
	// was_exchange finishes reading the request before copying the reply.
	// Proven non-delivery leaves the frame intact for the one safe retry.
	buf := pooled[:]
	// A full 64-worker inventory can exceed the 512 KiB invocation frame.
	switch r.URL.Path {
	case "/traces", "/metrics", "/nodes":
		buf = make([]byte, (4<<20)+3)
	}
	var n int
	var timing *C.was_timing
	if t.MeasureIPC {
		timing = new(C.was_timing)
	}
	for {
		remaining := time.Until(deadline)
		if err := r.Context().Err(); err != nil || remaining <= 0 {
			t.put(name, client)
			if err == nil {
				err = context.DeadlineExceeded
			}
			return nil, err
		}
		n = int(C.was_exchange(client, unsafe.Pointer(&frame[0]), C.size_t(len(frame)), unsafe.Pointer(&buf[0]), C.size_t(len(buf)), C.uint64_t(remaining), timing))
		// Retry only proven non-delivery on a stale pooled handle, once.
		if n != -1 || !reused {
			break
		}
		C.was_close(client)
		client = t.connect(name)
		if client == nil {
			return nil, unavailable()
		}
		reused = false
	}
	if n < 3 {
		C.was_close(client)
		if n == -1 {
			return nil, unavailable()
		}
		if n == -3 {
			return nil, fmt.Errorf("shared-memory execution outcome unknown: %w", context.DeadlineExceeded)
		}
		return nil, errors.New("shared-memory reply unavailable; execution outcome unknown")
	}
	t.put(name, client)
	if timing != nil {
		stats := &ExchangeTiming{
			SendNS: int64(timing.send_ns), WaitNS: int64(timing.wait_ns), ParkedNS: int64(timing.parked_ns),
			Parks: int64(timing.parks), EmptyWakes: int64(timing.empty_wakes),
		}
		r = r.WithContext(context.WithValue(r.Context(), timingKey{}, stats))
	}
	code := int(binary.LittleEndian.Uint16(buf))
	header := http.Header{}
	if buf[2] != 0 {
		header.Set("Was-Admission", "rejected")
	}
	if (code == 200 || code == 201 || code == 202) && r.URL.Path != "/metrics" && r.URL.Path != "/health" {
		header.Set("Content-Type", frameContentType(r.URL.Path))
	}
	payload := make([]byte, n-3)
	copy(payload, buf[3:n])
	return &http.Response{
		StatusCode: code, Status: fmt.Sprintf("%d %s", code, http.StatusText(code)),
		Header: header, Body: frameBody{bytes.NewBuffer(payload)},
		ContentLength: int64(len(payload)), Request: r,
	}, nil
}

// Shared-memory frames carry the route but omit HTTP content headers.
func frameContentType(path string) string {
	if strings.HasPrefix(path, "/raw/") {
		return "application/octet-stream"
	}
	return "application/json"
}

// Serve keeps one listener until ctx is cancelled, draining in-flight replies
// before closing the shared-memory server handle.
func Serve(ctx context.Context, addr string, handler http.Handler) error {
	name := C.CString(strings.TrimPrefix(addr, "shm://"))
	defer C.free(unsafe.Pointer(name))
	server := C.was_bind(name)
	if server == nil {
		return fmt.Errorf("cannot bind %s", addr)
	}
	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		C.was_close_listener(server)
	}()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			C.was_stop()
		case <-done:
		}
	}()
	fmt.Fprintln(os.Stderr, "listening on", addr)
	// Only this thread receives. The goroutine below owns a separate copy.
	buf := new(frameBuffer)
	for {
		var n C.size_t
		token := C.was_receive(server, unsafe.Pointer(&buf[0]), C.size_t(len(buf)), &n)
		if token == nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.New("shared memory receive failed")
		}
		frame := make([]byte, n)
		copy(frame, buf[:n])
		wg.Add(1)
		go func(tok unsafe.Pointer, frame []byte) {
			defer wg.Done()
			handle(handler, tok, frame)
		}(token, frame)
	}
}

func handle(handler http.Handler, token unsafe.Pointer, frame []byte) {
	rec := &shmResponseWriter{header: make(http.Header), code: 200}
	firstLine, body, ok := bytes.Cut(frame, []byte{'\n'})
	method := "GET"
	path := firstLine
	var traceparent []byte
	badFrame := false
	if m, rest, hasSpace := bytes.Cut(firstLine, []byte{' '}); hasSpace {
		method = string(m)
		if p, tp, hasTP := bytes.Cut(rest, []byte{' '}); hasTP {
			if !validTraceparentToken(tp) {
				badFrame = true
			} else {
				path = p
				traceparent = tp
			}
		} else {
			path = rest
		}
	} else if bytes.HasPrefix(path, []byte("/invoke/")) {
		method = "POST"
	}
	r, err := http.NewRequest(method, "http://local"+string(path), frameBody{bytes.NewBuffer(body)})
	if !ok || badFrame || err != nil || len(path) == 0 || path[0] != '/' {
		http.Error(rec, "invalid path", 400)
	} else {
		r.ContentLength = int64(len(body))
		r.Header.Set("Content-Type", frameContentType(r.URL.Path))
		if len(traceparent) > 0 {
			r.Header.Set("Traceparent", string(traceparent))
		}
		handler.ServeHTTP(rec, r)
	}
	data := rec.body.Bytes()
	C.was_reply(token, C.uint16_t(rec.code), C.bool(rec.header.Get("Was-Admission") == "rejected"), unsafe.Pointer(unsafe.SliceData(data)), C.size_t(len(data)))
}
