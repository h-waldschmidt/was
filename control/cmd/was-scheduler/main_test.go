package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"was/control/internal/auth"
)

func (s *scheduler) reserve(now time.Time) *node {
	s.mu.Lock()
	defer s.mu.Unlock()
	n, _, _ := s.chooseAt(selection{}, now, nil)
	return n
}

func TestPlacement(t *testing.T) {
	s := scheduler{nodes: []*node{{Capacity: 1}, {Capacity: 3}}}
	now := time.Now()
	for _, idx := range []int{0, 1, 1, 1} {
		if got := s.reserve(now); got != s.nodes[idx] {
			t.Fatalf("expected node %d", idx)
		}
	}
	if s.reserve(now) != nil {
		t.Fatal("overbooked")
	}
	s.release(s.nodes[0], true)
	if s.reserve(time.Now()) != nil {
		t.Fatal("ignored cooldown")
	}
	if s.reserve(time.Now().Add(2*time.Second)) != s.nodes[0] {
		t.Fatal("node did not recover")
	}
}

func TestConcurrentReservations(t *testing.T) {
	s := scheduler{nodes: []*node{{Capacity: 3}, {Capacity: 4}}}
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.reserve(time.Now()) != nil {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 7 {
		t.Fatalf("reserved %d slots", accepted.Load())
	}
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestFailover(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		rejected    bool
		err         error
		want, calls int
	}{
		{"dial", 0, false, &net.OpError{Op: "dial", Err: errors.New("refused")}, 200, 2},
		{"busy", 503, true, nil, 200, 2},
		{"unknown", 503, false, nil, 503, 1},
		{"lost reply", 0, false, io.ErrUnexpectedEOF, 502, 1},
		{"trap", 422, false, nil, 422, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := scheduler{nodes: []*node{{Address: "shm://a", Capacity: 1}, {Address: "192.0.2.1:8082", Capacity: 1}}}
			calls := 0
			s.client = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
				calls++
				body, _ := io.ReadAll(r.Body)
				r.Body.Close()
				if string(body) != `{"input":5}` {
					t.Fatal("lost request body")
				}
				resp := &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}
				if r.Host != "a" && r.Host != "192.0.2.1:8082" {
					t.Fatalf("unexpected host %s", r.Host)
				}
				if r.Host == "a" {
					if tc.err != nil {
						return nil, tc.err
					}
					resp.StatusCode = tc.status
					if tc.rejected {
						resp.Header.Set("Was-Admission", "rejected")
					}
				}
				return resp, nil
			})}
			r := httptest.NewRequest("POST", "/invoke/inc", strings.NewReader(`{"input":5}`))
			r.SetPathValue("name", "inc")
			w := httptest.NewRecorder()
			s.invoke(w, r)
			if w.Code != tc.want || calls != tc.calls || s.nodes[0].active+s.nodes[1].active != 0 {
				t.Fatalf("code %d, calls %d, nodes %+v", w.Code, calls, s.nodes)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	c := config{Nodes: []node{{Address: "shm://a", Capacity: 1}}}
	if c.validate() == nil {
		t.Fatal("implicit wildcard listener")
	}
	for _, bind := range []string{"127.0.0.1:0", "[::1]:80", "localhost:80", "shm://a"} {
		c.Listen = bind
		if c.validate() == nil {
			t.Errorf("accepted listen %s", bind)
		}
	}
	c.Listen = "192.0.2.2:8080"
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	c.Listen = "shm://scheduler"
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	c.Nodes = append(c.Nodes, node{Address: "192.0.2.2:8081", Capacity: 1})
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	c.Nodes = append(c.Nodes, c.Nodes[0])
	if c.validate() == nil {
		t.Fatal("duplicate replica")
	}
	c.Nodes = c.Nodes[:1]
	for _, address := range []string{"127.0.0.1:8081", "localhost:8081", "shm://", "0.0.0.0:80", "127.0.0.1:0", "[::ffff:127.0.0.1]:8081", "[fe80::1%en0]:80"} {
		c.Nodes[0].Address = address
		if c.validate() == nil {
			t.Errorf("accepted %s", address)
		}
	}
}

func TestDynamicOnlyStartup(t *testing.T) {
	c := config{Listen: "shm://scheduler"}
	if c.validate() == nil {
		t.Fatal("missing nodes key")
	}
	c.Nodes = []node{}
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	s := scheduler{listen: c.Listen}
	if s.reserve(time.Now()) != nil {
		t.Fatal("unexpected reservation before registration")
	}
	if n, _, _ := s.chooseAt(selection{lease: true}, time.Now(), nil); n != nil {
		t.Fatal("unexpected placement before registration")
	}
}

func TestPlaceLease(t *testing.T) {
	s := scheduler{nodes: []*node{
		{Address: "shm://a", Capacity: 1},
		{Address: "shm://b", Capacity: 1},
	}}

	// Invalid function name returns 400.
	r := httptest.NewRequest("GET", "/place/..", nil)
	r.SetPathValue("name", "..")
	w := httptest.NewRecorder()
	s.place(w, r)
	if w.Code != 400 {
		t.Fatalf("expected 400 for invalid name, got %d", w.Code)
	}

	// Default placement rotates across equal-utilization nodes: shm://a, then shm://b.
	r = httptest.NewRequest("GET", "/place/inc", nil)
	r.SetPathValue("name", "inc")
	w = httptest.NewRecorder()
	s.place(w, r)
	if w.Code != 200 {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	var lease struct {
		Address string `json:"address"`
		LeaseMS int64  `json:"lease_ms"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || lease.Address != "shm://a" || lease.LeaseMS != defaultLeaseMS {
		t.Fatalf("unexpected lease: %+v (%v)", lease, err)
	}
	r = httptest.NewRequest("GET", "/place/inc", nil)
	r.SetPathValue("name", "inc")
	w = httptest.NewRecorder()
	s.place(w, r)
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || lease.Address != "shm://b" {
		t.Fatalf("expected round-robin shm://b, got %+v", lease)
	}

	// Excluding shm://a filters it for this request without blacklisting it globally.
	r = httptest.NewRequest("GET", "/place/inc?exclude=shm://a", nil)
	r.SetPathValue("name", "inc")
	w = httptest.NewRecorder()
	s.place(w, r)
	if w.Code != 200 {
		t.Fatalf("expected 200 after exclude, got %d", w.Code)
	}
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || lease.Address != "shm://b" {
		t.Fatalf("expected shm://b after exclude, got %+v", lease)
	}

	// Next request without exclude still sees shm://a healthy (no global cooldown DoS).
	r = httptest.NewRequest("GET", "/place/inc", nil)
	r.SetPathValue("name", "inc")
	w = httptest.NewRecorder()
	s.place(w, r)
	if err := json.Unmarshal(w.Body.Bytes(), &lease); err != nil || lease.Address != "shm://a" {
		t.Fatalf("expected shm://a still healthy after per-request exclude, got %+v", lease)
	}

	// When both nodes are in scheduler-driven cooldown -> 503.
	s.nodes[0].retryAt = time.Now().Add(time.Second)
	s.nodes[1].retryAt = time.Now().Add(time.Second)
	r = httptest.NewRequest("GET", "/place/inc", nil)
	r.SetPathValue("name", "inc")
	w = httptest.NewRecorder()
	s.place(w, r)
	if w.Code != 503 {
		t.Fatalf("expected 503 when all nodes in cooldown, got %d", w.Code)
	}
}

func TestDynamicNodeRegistration(t *testing.T) {
	s := scheduler{listen: "shm://scheduler", nodes: []*node{{Address: "shm://a", Capacity: 1}}}

	// Reject loopback and self-listen registration.
	for _, body := range []string{
		`{"address":"127.0.0.1:8081","capacity":2}`,
		`{"address":"shm://scheduler","capacity":2}`,
	} {
		r := httptest.NewRequest("POST", "/nodes/register", strings.NewReader(body))
		w := httptest.NewRecorder()
		s.registerNode(w, r)
		if w.Code != 400 {
			t.Fatalf("expected 400 for %s, got %d", body, w.Code)
		}
	}

	// Hold an active reservation across slice-growing registrations to verify no pointer aliasing bug.
	reserved := s.reserve(time.Now())
	if reserved == nil || reserved.Address != "shm://a" {
		t.Fatal("failed to reserve shm://a")
	}
	for i := 1; i <= 8; i++ {
		r := httptest.NewRequest("POST", "/nodes/register", strings.NewReader(`{"address":"192.0.2.`+string(rune('0'+i))+`:8082","capacity":4}`))
		w := httptest.NewRecorder()
		s.registerNode(w, r)
		if w.Code != 200 {
			t.Fatalf("expected 200 for valid registration %d, got %d", i, w.Code)
		}
	}
	s.release(reserved, false)
	if s.nodes[0].active != 0 {
		t.Fatalf("active count leaked after slice growth: %d", s.nodes[0].active)
	}

	// List nodes shows registered entries.
	r := httptest.NewRequest("GET", "/nodes", nil)
	w := httptest.NewRecorder()
	s.listNodes(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "192.0.2.1:8082") {
		t.Fatalf("unexpected /nodes response: %d %s", w.Code, w.Body.String())
	}
}

func TestDynamicNodeHeartbeatExpiryAndAuth(t *testing.T) {
	s := scheduler{
		listen:       "shm://scheduler",
		heartbeatTTL: 50 * time.Millisecond,
		nodes:        []*node{{Address: "shm://static", Capacity: 1}},
	}
	r := httptest.NewRequest("POST", "/nodes/register", strings.NewReader(`{"address":"192.0.2.50:8082","capacity":4}`))
	w := httptest.NewRecorder()
	s.registerNode(w, r)
	if w.Code != 200 {
		t.Fatalf("register failed: %d", w.Code)
	}
	now := time.Now()
	if got := s.reserve(now); got == nil {
		t.Fatal("expected node")
	} else {
		s.release(got, false)
	}
	later := now.Add(100 * time.Millisecond)
	if n, _, _ := s.chooseAt(selection{lease: true, exclude: "shm://static"}, later, nil); n != nil {
		t.Fatalf("expected expired dynamic node to be skipped, got %q", n.Address)
	}
	if got := s.reserve(later); got == nil || got.Address != "shm://static" {
		t.Fatalf("expected static node to remain available, got %+v", got)
	}

	// Verify 503 includes Was-Admission: rejected when no capacity is available.
	sFull := scheduler{nodes: []*node{{Address: "shm://a", Capacity: 1, active: 1}}}
	reqPlace := httptest.NewRequest("GET", "/place/inc", nil)
	reqPlace.SetPathValue("name", "inc")
	recPlace := httptest.NewRecorder()
	sFull.place(recPlace, reqPlace)
	if recPlace.Code != 503 || recPlace.Header().Get("Was-Admission") != "rejected" {
		t.Fatalf("expected 503 + Was-Admission: rejected, got %d %q", recPlace.Code, recPlace.Header().Get("Was-Admission"))
	}

	// Remote auth middleware protects non-health routes and exempts GET /health.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /nodes", s.listNodes)
	mux.HandleFunc("POST /nodes/drain", s.drainNode)
	h := wrapRemoteAuth(mux, "secret-token", "admin-token")

	reqHealth := httptest.NewRequest("GET", "/health", nil)
	reqHealth.RemoteAddr = "192.0.2.99:55555"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, reqHealth)
	if rec.Code != 200 {
		t.Fatalf("expected /health 200 without auth, got %d", rec.Code)
	}

	reqUnauth := httptest.NewRequest("GET", "/nodes", nil)
	reqUnauth.RemoteAddr = "192.0.2.99:55555"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqUnauth)
	if rec.Code != 401 {
		t.Fatalf("expected /nodes 401 without auth, got %d", rec.Code)
	}

	reqAuth := httptest.NewRequest("GET", "/nodes", nil)
	reqAuth.RemoteAddr = "192.0.2.99:55555"
	reqAuth.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqAuth)
	if rec.Code != 200 {
		t.Fatalf("expected /nodes 200 with valid auth, got %d", rec.Code)
	}

	// Data token rejected on admin /nodes/drain; admin token accepted and stops routing to drained node.
	reqDrainData := httptest.NewRequest("POST", "/nodes/drain", strings.NewReader(`{"address":"shm://static","drain":true}`))
	reqDrainData.RemoteAddr = "192.0.2.99:55555"
	reqDrainData.Header.Set("Authorization", "Bearer secret-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqDrainData)
	if rec.Code != 401 {
		t.Fatalf("expected /nodes/drain 401 with data token, got %d", rec.Code)
	}

	reqDrainAdmin := httptest.NewRequest("POST", "/nodes/drain", strings.NewReader(`{"address":"shm://static","drain":true}`))
	reqDrainAdmin.RemoteAddr = "192.0.2.99:55555"
	reqDrainAdmin.Header.Set("Authorization", "Bearer admin-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, reqDrainAdmin)
	if rec.Code != 200 {
		t.Fatalf("expected /nodes/drain 200 with admin token, got %d", rec.Code)
	}
	if n, _, _ := s.chooseAt(selection{lease: true}, later, nil); n != nil {
		t.Fatal("drained node was still selected for lease")
	}
}

func TestTLSConfigValidationAndMTLS(t *testing.T) {
	// Config validation rejects mismatched cert/key, client CA without cert, and TLS on shm://.
	base := config{Listen: "192.0.2.2:8443", Nodes: []node{{Address: "shm://a", Capacity: 1}}}
	c1 := base
	c1.TLSCert = "a.crt"
	if c1.validate() == nil {
		t.Fatal("accepted tls_cert without tls_key")
	}
	c2 := base
	c2.TLSClientCA = "ca.crt"
	if c2.validate() == nil {
		t.Fatal("accepted tls_client_ca without cert/key")
	}
	c3 := base
	c3.Listen = "shm://scheduler"
	c3.TLSCert, c3.TLSKey = "a.crt", "a.key"
	if c3.validate() == nil {
		t.Fatal("accepted TLS on shm:// listen")
	}

	// Generate an ephemeral self-signed ECDSA certificate and verify auth.ServerTLS enforces TLS 1.3 + mTLS.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "was-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	tlsCfg, err := auth.ServerTLS(certPath, keyPath, certPath)
	if err != nil {
		t.Fatal(err)
	}
	if tlsCfg.MinVersion != tls.VersionTLS13 || tlsCfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("unexpected TLS config: min=%x clientAuth=%v", tlsCfg.MinVersion, tlsCfg.ClientAuth)
	}
}

func TestPeriodicFencingLeases(t *testing.T) {
	t0 := time.Now()
	s := newPeriodicCoordinator(t0.Add(-5*time.Second), 0)

	// 1) Initial acquisition by node-a -> granted, epoch=1.
	l1, ok, full := s.acquireLeaseAt("heartbeat", "node-a", 2*time.Second, t0)
	if !ok || full || l1.epoch != 1 || l1.holder != "node-a" {
		t.Fatalf("unexpected initial lease: %+v ok=%v full=%v", l1, ok, full)
	}

	// 2) Same holder renews -> granted, epoch stays 1.
	l2, ok, _ := s.acquireLeaseAt("heartbeat", "node-a", 2*time.Second, t0.Add(time.Second))
	if !ok || l2.epoch != 1 {
		t.Fatalf("unexpected renewal: %+v ok=%v", l2, ok)
	}

	// 3) Competing standby node-b before expiry -> rejected (409), epoch stays 1.
	l3, ok, _ := s.acquireLeaseAt("heartbeat", "node-b", 2*time.Second, t0.Add(2*time.Second))
	if ok || l3.holder != "node-a" || l3.epoch != 1 {
		t.Fatalf("standby should be fenced out: %+v ok=%v", l3, ok)
	}

	short, ok, _ := s.acquireLeaseAt("heartbeat", "node-a", 500*time.Millisecond, t0.Add(2*time.Second))
	if !ok || !short.expiresAt.Equal(l2.expiresAt) {
		t.Fatal("short renewal invalidated a grant")
	}

	// 4) At expiry, node-b takes over with a new epoch.
	l4, ok, _ := s.acquireLeaseAt("heartbeat", "node-b", 2*time.Second, t0.Add(3*time.Second))
	if !ok || l4.holder != "node-b" || l4.epoch != 2 {
		t.Fatalf("expected fenced failover to node-b epoch=2: %+v ok=%v", l4, ok)
	}

	// 5) HTTP handler returns 200 for holder, 409 for competing standby, and GET /leases lists it.
	r := httptest.NewRequest("POST", "/leases/ctrl", strings.NewReader(`{"holder":"a","ttl_ms":5000}`))
	r.SetPathValue("name", "ctrl")
	w := httptest.NewRecorder()
	s.handleLease(w, r)
	if w.Code != 200 {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	r2 := httptest.NewRequest("POST", "/leases/ctrl", strings.NewReader(`{"holder":"b","ttl_ms":5000}`))
	r2.SetPathValue("name", "ctrl")
	w2 := httptest.NewRecorder()
	s.handleLease(w2, r2)
	if w2.Code != 409 {
		t.Fatalf("expected 409 conflict for standby, got %d", w2.Code)
	}
	wList := httptest.NewRecorder()
	s.listLeases(wList, httptest.NewRequest("GET", "/leases", nil))
	if wList.Code != 200 || !strings.Contains(wList.Body.String(), `"ctrl"`) {
		t.Fatalf("expected ctrl in GET /leases, got %d %s", wList.Code, wList.Body.String())
	}
}

func TestRemotePlacementSkipsSharedMemory(t *testing.T) {
	s := scheduler{listen: "192.0.2.2:8080", nodes: []*node{{Address: "shm://a", Capacity: 1}, {Address: "192.0.2.3:8080", Capacity: 1}}}
	r := httptest.NewRequest("GET", "/place/inc", nil)
	r.SetPathValue("name", "inc")
	w := httptest.NewRecorder()
	s.place(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "192.0.2.3:8080") {
		t.Fatalf("invalid remote placement: %s", w.Body)
	}
}

func TestRejectTLSAlias(t *testing.T) {
	base := node{Address: "https://192.0.2.3:8080", Capacity: 1}
	c := config{Listen: "shm://scheduler", Nodes: []node{base, {Address: "192.0.2.3:8080", Capacity: 1}}}
	if c.validate() == nil {
		t.Fatal("duplicate TCP endpoint accepted")
	}
	s := scheduler{listen: c.Listen, nodes: []*node{&base}}
	r := httptest.NewRequest("POST", "/nodes/register", strings.NewReader(`{"address":"192.0.2.3:8080","capacity":1}`))
	w := httptest.NewRecorder()
	s.registerNode(w, r)
	if w.Code != 409 {
		t.Fatalf("expected registration conflict, got %d", w.Code)
	}
}

func TestLostReplyTCPNoReplay(t *testing.T) {
	// Node 1 accepts the TCP connection, consumes the HTTP request, and closes
	// the socket without writing a response (ambiguous lost reply).
	ln1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln1.Close()
	var n1Calls atomic.Int32
	go func() {
		for {
			c, err := ln1.Accept()
			if err != nil {
				return
			}
			n1Calls.Add(1)
			buf := make([]byte, 4096)
			_, _ = c.Read(buf)
			_ = c.Close() // Abrupt EOF after receiving request
		}
	}()

	// Node 2 is a healthy replica that must NOT receive a replayed call.
	var n2Calls atomic.Int32
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n2Calls.Add(1)
		w.WriteHeader(200)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv2.Close()

	s := scheduler{
		nodes: []*node{
			{Address: ln1.Addr().String(), Capacity: 1},
			{Address: strings.TrimPrefix(srv2.URL, "http://"), Capacity: 1},
		},
		client: &http.Client{Timeout: 2 * time.Second},
	}
	r := httptest.NewRequest("POST", "/invoke/inc", strings.NewReader(`{"input":41}`))
	r.SetPathValue("name", "inc")
	w := httptest.NewRecorder()
	s.invoke(w, r)

	if w.Code != 502 {
		t.Fatalf("expected 502 on lost TCP reply, got %d", w.Code)
	}
	if n1Calls.Load() != 1 || n2Calls.Load() != 0 {
		t.Fatalf("ambiguous lost reply must not replay: n1=%d n2=%d", n1Calls.Load(), n2Calls.Load())
	}
	if s.nodes[0].active != 0 || s.nodes[1].active != 0 {
		t.Fatalf("leaked active slots after lost reply: %+v %+v", s.nodes[0], s.nodes[1])
	}
}

func TestLeaseGraceWindowPreventsSplitBrain(t *testing.T) {
	now := time.Now()
	s := newPeriodicCoordinator(now, 0)
	if _, granted, full := s.acquireLeaseAt("ctrl", "node-b", 5*time.Second, now); granted || full {
		t.Fatal("expected lease to be withheld during startup grace window")
	}
	l, granted, full := s.acquireLeaseAt("ctrl", "node-b", 5*time.Second, now.Add(5*time.Second))
	if !granted || full || l.epoch != 1 || l.holder != "node-b" {
		t.Fatalf("expected lease grant after grace window, got %+v granted=%v full=%v", l, granted, full)
	}
}

func TestPeriodicGrantsFitRestartWindow(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		grace  int
		status int
	}{{0, 400}, {5000, 400}, {10000, 200}} {
		s := newPeriodicCoordinator(now.Add(-time.Minute), tc.grace)
		r := httptest.NewRequest("POST", "/leases/f", strings.NewReader(`{"holder":"a","ttl_ms":10000}`))
		r.SetPathValue("name", "f")
		w := httptest.NewRecorder()
		s.handleLease(w, r)
		if w.Code != tc.status {
			t.Fatalf("grace %d: unexpected grant %d", tc.grace, w.Code)
		}
	}
	c := config{Listen: "shm://coord", Nodes: []node{}, LeaseGraceMS: 4999}
	if c.validate() == nil {
		t.Fatal("restart window shorter than worker lease")
	}
}

func TestRemoteManagementDisabledWithoutAdmin(t *testing.T) {
	for _, path := range []string{"/nodes/register", "/nodes/drain", "/nodes/remove", "/leases/tick"} {
		req := httptest.NewRequest("POST", path, nil)
		req.RemoteAddr = "192.0.2.99:55555"
		req.Header.Set("Authorization", "Bearer data")
		rec := httptest.NewRecorder()
		wrapRemoteAuth(http.NotFoundHandler(), "data", "").ServeHTTP(rec, req)
		if rec.Code != 403 {
			t.Errorf("%s returned %d", path, rec.Code)
		}
	}
}

func TestScopedJobWait(t *testing.T) {
	calls := 0
	backend := transport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host != "worker" || r.URL.RequestURI() != "/clients/owner/jobs/inc/job-id?wait_ms=1000" {
			t.Fatal(r.URL)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{}"))}, nil
	})
	s := scheduler{nodes: []*node{{Address: "shm://worker", Capacity: 1}}, client: &http.Client{Transport: backend}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /workers/{worker}/jobs/{name}/{id}", func(w http.ResponseWriter, r *http.Request) {
		r.SetPathValue("jobOwner", "owner")
		s.workerRequest(w, r)
	})
	for _, query := range []string{"wait_ms=1000", "wait_ms=-1", "wait_ms=1001", "wait_ms=1&wait_ms=2", "owner=other", "wait_ms=1&owner=other"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/workers/worker/jobs/inc/job-id?"+query, nil))
		if (query == "wait_ms=1000" && w.Code != 200) || (query != "wait_ms=1000" && w.Code != 400) || calls != 1 {
			t.Fatalf("query %q returned %d after %d backend calls", query, w.Code, calls)
		}
	}
}

func TestWorkerRequestNeverChangesReplica(t *testing.T) {
	for _, scenario := range []struct {
		name string
		busy bool
		fail bool
		want int
	}{
		{"success", false, false, 201},
		{"saturated", true, false, 503},
		{"unavailable", false, true, 502},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			first := &node{Address: "shm://first", Capacity: 2}
			second := &node{Address: "shm://second", Capacity: 1}
			if scenario.busy {
				second.active = 1
			}
			calls := 0
			backend := transport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Host != "second" || r.URL.Path != "/functions/calc" {
					t.Fatal(r.URL)
				}
				if scenario.fail {
					return nil, &net.OpError{Op: "dial", Err: errors.New("worker unavailable")}
				}
				return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})
			s := scheduler{nodes: []*node{first, second}, client: &http.Client{Transport: backend}}
			mux := http.NewServeMux()
			mux.HandleFunc("POST /workers/{worker}/functions/{name}", s.workerRequest)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("POST", "/workers/second/functions/calc", nil))
			if w.Code != scenario.want || calls != 1-second.active || first.active != 0 {
				t.Fatalf("status %d calls %d", w.Code, calls)
			}
		})
	}
}
