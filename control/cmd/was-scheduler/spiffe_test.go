package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/proto/spiffe/workload"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc"

	"was/control/internal/identity"
)

// Only the agent is a fixture. The Workload API client, TLS handshake,
// authorization, connection reuse and dispatch use the production code.
type testAgent struct {
	workload.UnimplementedSpiffeWorkloadAPIServer
	initial *workload.X509SVIDResponse
	updates chan *workload.X509SVIDResponse
}

func (a *testAgent) FetchX509SVID(_ *workload.X509SVIDRequest, stream grpc.ServerStreamingServer[workload.X509SVIDResponse]) error {
	for msg := a.initial; ; {
		if err := stream.Send(msg); err != nil {
			return err
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case msg = <-a.updates:
		}
	}
}

func agent(t *testing.T, initial *workload.X509SVIDResponse) *testAgent {
	t.Helper()
	// Unix socket paths have a short platform-dependent length limit.
	dir, err := os.MkdirTemp("", "wa-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "api")
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	a := &testAgent{initial: initial, updates: make(chan *workload.X509SVIDResponse, 1)}
	workload.RegisterSpiffeWorkloadAPIServer(srv, a)
	go srv.Serve(l)
	t.Cleanup(srv.Stop)
	t.Setenv("SPIFFE_ENDPOINT_SOCKET", "unix://"+path)
	return a
}

func authority(t *testing.T) func(...spiffeid.ID) *workload.X509SVIDResponse {
	t.Helper()
	key := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey := key()
	now := time.Now()
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "WAS test issuer"}, IsCA: true, BasicConstraintsValid: true,
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageCertSign}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	serial := int64(1)
	return func(ids ...spiffeid.ID) *workload.X509SVIDResponse {
		msg := new(workload.X509SVIDResponse)
		for _, id := range ids {
			k := key()
			serial++
			cert := &x509.Certificate{SerialNumber: big.NewInt(serial), URIs: []*url.URL{id.URL()}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, BasicConstraintsValid: true,
				KeyUsage:    x509.KeyUsageDigitalSignature,
				ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
			der, err := x509.CreateCertificate(rand.Reader, cert, ca, &k.PublicKey, caKey)
			if err != nil {
				t.Fatal(err)
			}
			private, err := x509.MarshalPKCS8PrivateKey(k)
			if err != nil {
				t.Fatal(err)
			}
			msg.Svids = append(msg.Svids, &workload.X509SVID{SpiffeId: id.String(), X509Svid: der, X509SvidKey: private, Bundle: root})
		}
		return msg
	}
}

func TestWorkloadProxy(t *testing.T) {
	var c config
	if err := json.Unmarshal([]byte(`{"listen":"192.0.2.1:8443","nodes":[{"address":"shm://worker","capacity":3,"spiffe_id":"spiffe://example.org/a/worker"},
 {"address":"shm://neighbor","capacity":1,"spiffe_id":"spiffe://example.org/a/neighbor"}],
 "spiffe":{"id":"spiffe://example.org/a/proxy","max_in_flight":2,
 "grants":[{"client":"spiffe://example.org/a/caller","max_in_flight":1,"invoke":["inc"]},
           {"client":"spiffe://example.org/a/second","invoke":["inc"]}]}}`), &c); err != nil {
		t.Fatal(err)
	}
	policy, err := c.permissions()
	if err != nil {
		t.Fatal(err)
	}
	serverID, caller := c.SPIFFE.ID, c.SPIFFE.Grants[0].Client
	second := c.SPIFFE.Grants[1].Client
	other := spiffeid.RequireFromString("spiffe://example.org/b/caller")
	issue := authority(t)
	a := agent(t, issue(other, serverID))
	if unexpected, err := identity.Open(t.Context(), caller); err == nil {
		unexpected.Close()
		t.Fatal("accepted missing identity")
	}
	source, err := identity.Open(t.Context(), serverID)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	var calls atomic.Int32
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	backend := transport(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) <= 2 {
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Spiffe-ID") != "" {
			t.Error("forwarded client credentials")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	s := scheduler{heartbeatTTL: time.Minute, nodes: []*node{&c.Nodes[0], &c.Nodes[1]}, client: &http.Client{Transport: backend}}
	cfg, mux := s.workloadRoutes(source, policy)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: s.workerControl(source, policy, mux), ConnContext: peerContext}
	go srv.Serve(tls.NewListener(listener, cfg))
	defer srv.Close()
	endpoint := "https://" + listener.Addr().String()

	worker := c.Nodes[0].WorkerID
	peers := issue(other, caller, second, worker)
	agent(t, peers)
	client := func(id, expected spiffeid.ID) *http.Client {
		tlsCfg, src, err := identity.Client(t.Context(), id.String(), expected.String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { src.Close() })
		cl := &http.Client{Transport: &http.Transport{TLSClientConfig: tlsCfg}, Timeout: 3 * time.Second}
		t.Cleanup(cl.CloseIdleConnections)
		return cl
	}
	denied := func(cl *http.Client) {
		resp, err := cl.Post(endpoint+"/invoke/inc", "application/json", nil)
		if err == nil {
			resp.Body.Close()
			t.Fatal("unexpected TLS success")
		}
	}
	denied(client(other, serverID))
	denied(client(caller, other))
	cl := client(caller, serverID)
	check := func(path string, status int) int64 {
		req, _ := http.NewRequest("POST", endpoint+path, nil)
		req.Header.Set("X-Spiffe-ID", other.String())
		req.Header.Set("Authorization", "Bearer ignored")
		resp, err := cl.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != status {
			t.Fatalf("%s: got %d want %d", path, resp.StatusCode, status)
		}
		return resp.TLS.PeerCertificates[0].SerialNumber.Int64()
	}
	wc := client(worker, serverID)
	post := func(t *testing.T, client *http.Client, path, body string, want int) {
		t.Helper()
		resp, err := client.Post(endpoint+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != want {
			t.Fatalf("%s: got %d want %d", path, resp.StatusCode, want)
		}
	}
	const register = "/workers/worker/register"
	const renewal = `{"instance":"next","heartbeat_ms":1000}`
	t.Run("registration", func(t *testing.T) {
		const body = `{"instance":"first","heartbeat_ms":1000}`
		post(t, cl, "/invoke/inc", "", 503)
		post(t, cl, register, body, 403)
		post(t, wc, "/workers/neighbor/register", body, 403)
		post(t, wc, "/workers/neighbor/drain", body, 403)
		post(t, wc, "/invoke/inc", "", 403)
		post(t, wc, register, `{"instance":"first","heartbeat_ms":1000,"capacity":31}`, 400)
		post(t, wc, register, `{"instance":"first","heartbeat_ms":40000}`, 400)
		post(t, wc, register, body, 204)
		post(t, wc, register, body, 204)
		post(t, wc, "/workers/worker/drain", body, 204)
		post(t, wc, register, body, 409)
		post(t, cl, "/invoke/inc", "", 503)
		post(t, wc, register, renewal, 204)
		post(t, wc, "/workers/worker/drain", body, 409)
	})
	if t.Failed() {
		return
	}
	post(t, wc, register, renewal, 204)
	t.Run("shared and per-workload limits", func(t *testing.T) {
		b := client(second, serverID)
		results := make(chan int, 2)
		defer func() {
			close(release)
			if !t.Failed() {
				for range 2 {
					if code := <-results; code != 200 {
						t.Errorf("in-flight request returned %d", code)
					}
				}
			}
		}()
		hold := func(c *http.Client) {
			go func() {
				resp, err := c.Post(endpoint+"/invoke/inc", "application/json", nil)
				if err != nil {
					results <- 0
					return
				}
				resp.Body.Close()
				results <- resp.StatusCode
			}()
			select {
			case <-entered:
			case code := <-results:
				t.Fatalf("request exited early with %d", code)
			case <-time.After(2 * time.Second):
				t.Fatal("request did not reach worker")
			}
		}
		reject := func(c *http.Client) {
			resp, err := c.Post(endpoint+"/raw/inc", "application/octet-stream", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != 503 || resp.Header.Get("Was-Admission") != "rejected" {
				t.Fatalf("expected marked refusal, got %s", resp.Status)
			}
		}
		hold(cl)
		reject(cl)
		hold(b)
		reject(b)
		// A saturated tenant must still be able to renew its worker.
		post(t, wc, register, renewal, 204)
		if calls.Load() != 2 {
			t.Fatal("refusal reached worker")
		}
	})
	if t.Failed() {
		return
	}
	serial := check("/invoke/inc", 200)
	check("/raw/inc", 200)
	check("/invoke/square", 403)
	check("/workers/worker/functions/inc", 403)
	check("/workers/worker/async/inc", 403)
	check("/raw/square", 403)
	check("/nodes/register", 404)
	check("/leases/inc", 404)
	check("/invoke/inc%2Fother", 403)
	path := filepath.Join(t.TempDir(), "revocations.json")
	reload := func(entries ...string) {
		t.Helper()
		data, err := json.Marshal(append([]string{}, entries...))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if err := s.reloadRevocations(path, serverID); err != nil {
			t.Fatal(err)
		}
	}
	// A cached TLS session must observe both kinds of revocation, and
	// reconnecting with the original certificate must fail at handshake.
	reload(caller.String())
	check("/invoke/inc", 403)
	denied(client(caller, serverID))
	reload(fmt.Sprintf("sha256:%x", sha256.Sum256(peers.Svids[1].X509Svid)))
	check("/invoke/inc", 403)
	denied(client(caller, serverID))
	// Same ID under a freshly issued certificate remains eligible.
	agent(t, issue(caller))
	post(t, client(caller, serverID), "/invoke/inc", "", 200)
	reload(fmt.Sprintf("sha256:%x", sha256.Sum256(peers.Svids[3].X509Svid)))
	post(t, wc, register, renewal, 403)
	check("/invoke/inc", 503)
	reload()
	check("/invoke/inc", 503)
	post(t, wc, register, renewal, 204)
	reload(worker.String())
	check("/invoke/inc", 503)
	post(t, wc, register, renewal, 403)
	reload()
	post(t, wc, register, renewal, 204)
	reload(serverID.String())
	check("/invoke/inc", 403)
	denied(client(caller, serverID))
	reload()
	post(t, wc, register, renewal, 204)
	update := func(msg *workload.X509SVIDResponse) {
		a.updates <- msg
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := source.WaitUntilUpdated(ctx); err != nil {
			t.Fatal(err)
		}
	}
	previous := fmt.Sprintf("sha256:%x", sha256.Sum256(a.initial.Svids[1].X509Svid))
	update(issue(serverID))
	// The old server leaf belongs to the established session even after rotation.
	reload(previous)
	check("/invoke/inc", 403)
	wc.CloseIdleConnections()
	post(t, wc, register, renewal, 204)
	cl.CloseIdleConnections()
	if check("/invoke/inc", 200) == serial {
		t.Fatal("old certificate after rotation")
	}
	update(issue(other))
	check("/invoke/inc", 403)
	update(issue(serverID))
	check("/invoke/inc", 200)
	// Replacing the trust root also affects already-established connections.
	update(authority(t)(serverID))
	check("/invoke/inc", 403)
	if calls.Load() != 7 {
		t.Fatalf("dispatched %d calls", calls.Load())
	}
}

func TestWorkloadPolicyRejectsUnsafeConfig(t *testing.T) {
	for name, change := range map[string]func(*config){
		"worker is client": func(c *config) { c.Nodes[0].WorkerID = c.SPIFFE.Grants[0].Client },
		"worker is proxy":  func(c *config) { c.Nodes[0].WorkerID = c.SPIFFE.ID },
		"missing worker":   func(c *config) { c.Nodes[0].WorkerID = spiffeid.ID{} },
		"short ttl":        func(c *config) { c.HeartbeatTTLMS = 999 },
		"duplicate workers": func(c *config) {
			c.Nodes = append(c.Nodes, node{Address: "shm://worker2", Capacity: 1, WorkerID: c.Nodes[0].WorkerID})
		},
		"zero tenant quota":      func(c *config) { c.SPIFFE.MaxInFlight = new(0) },
		"too large tenant quota": func(c *config) { c.SPIFFE.MaxInFlight = new(2) },
		"negative caller quota":  func(c *config) { c.SPIFFE.Grants[0].MaxInFlight = new(-1) },
		"caller above tenant": func(c *config) {
			c.Nodes[0].Capacity = 3
			c.SPIFFE.MaxInFlight = new(1)
			c.SPIFFE.Grants[0].MaxInFlight = new(2)
		},
		"deploy without audit": func(c *config) { c.SPIFFE.Grants[0].Deploy = []string{"inc"} },
		"delete without audit": func(c *config) { c.SPIFFE.Grants[0].Delete = []string{"inc"} },
		"public":               func(c *config) { c.AllowAnonymous = true },
		"bearer":               func(c *config) { c.AdminToken = "admin" },
		"file TLS":             func(c *config) { c.TLSCert = "cert" },
		"local listener":       func(c *config) { c.Listen = "shm://proxy" },
		"remote backend":       func(c *config) { c.Nodes[0].Address = "192.0.2.1:8000" },
		"empty":                func(c *config) { c.SPIFFE.Grants = nil },
		"wildcard":             func(c *config) { c.SPIFFE.Grants[0].Invoke = []string{"*"} },
		"duplicate":            func(c *config) { c.SPIFFE.Grants = append(c.SPIFFE.Grants, c.SPIFFE.Grants[0]) },
		"missing caller":       func(c *config) { c.SPIFFE.Grants[0].Client = spiffeid.ID{} },
	} {
		t.Run(name, func(t *testing.T) {
			c := config{Listen: "192.0.2.2:8443", Nodes: []node{{Address: "shm://worker", Capacity: 1, WorkerID: spiffeid.RequireFromString("spiffe://example.org/worker")}},
				SPIFFE: &spiffeConfig{ID: spiffeid.RequireFromString("spiffe://example.org/proxy"),
					Grants: []grant{{Client: spiffeid.RequireFromString("spiffe://example.org/caller"), Invoke: []string{"inc"}}}}}
			change(&c)
			if _, err := c.permissions(); err == nil {
				t.Fatal("unsafe config accepted")
			}
		})
	}
}

func TestFullTenantReturnsCallerSlot(t *testing.T) {
	tenant := make(chan struct{}, 2)
	first := clientPolicy{tenant: tenant}
	other := clientPolicy{tenant: tenant, caller: make(chan struct{}, 1)}
	if !first.acquire() || !first.acquire() {
		t.Fatal("failed to fill tenant")
	}
	if other.acquire() {
		t.Fatal("exceeded tenant quota")
	}
	first.release()
	if !other.acquire() {
		t.Fatal("tenant refusal leaked caller slot")
	}
	if other.acquire() {
		t.Fatal("exceeded caller quota")
	}
	first.release()
	other.release()
	if len(tenant) != 0 || len(other.caller) != 0 {
		t.Fatal("slots left in use")
	}
}
