// Command was-scheduler dispatches on-demand invocations to configured and registered workers.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/urfave/cli/v2"
	"golang.org/x/net/netutil"

	"was/control/internal/auth"
	"was/control/internal/identity"
	"was/control/internal/local"
	"was/control/internal/usage"
)

const maxNodes = 64
const defaultHeartbeatTTL = 15 * time.Second

type node struct {
	Functions    functionList `json:"functions,omitzero"`
	Builds       buildList    `json:"builds,omitzero"`
	registration session
	WorkerID     spiffeid.ID `json:"spiffe_id,omitempty"`
	instance     string
	validUntil   time.Time
	leaseUntil   time.Time // latest outstanding direct placement, across renewals
	Address      string    `json:"address"`
	Capacity     int       `json:"capacity"`
	active       int
	retryAt      time.Time
	lastSeen     time.Time
	dynamic      bool
	draining     bool
}

type config struct {
	Operator       *operatorConfig `json:"operator"`
	SPIFFE         *spiffeConfig   `json:"spiffe"`
	AllowAnonymous bool            `json:"allow_anonymous"`
	Listen         string          `json:"listen"`
	Nodes          []node          `json:"nodes"`
	AuthToken      string          `json:"auth_token"`
	AdminToken     string          `json:"admin_token"`
	HeartbeatTTLMS int             `json:"heartbeat_ttl_ms"`
	LeaseGraceMS   int             `json:"lease_grace_ms"`
	TLSCert        string          `json:"tls_cert"`
	TLSKey         string          `json:"tls_key"`
	TLSClientCA    string          `json:"tls_client_ca"`
}

func (c config) validate() error {
	if !local.Valid(c.Listen) {
		bind, err := netip.ParseAddrPort(c.Listen)
		if err != nil || !bind.Addr().IsGlobalUnicast() || bind.Addr().Is4In6() || bind.Addr().Zone() != "" {
			return fmt.Errorf("expected shm://NAME or LAN IP:port for listen, got %q", c.Listen)
		}
	}
	if c.Nodes == nil || len(c.Nodes) > maxNodes {
		return errors.New("expected nodes array of up to 64 workers (use [] for dynamic registration)")
	}
	seen := make(map[string]bool)
	for _, n := range c.Nodes {
		if !(inventory{n.Functions, n.Builds}).valid() {
			return errors.New("builds must match the declared functions and include both SHA-256 digests")
		}
		if !n.WorkerID.IsZero() && n.Functions != nil {
			return errors.New("SPIFFE workers advertise functions at registration")
		}
		if !n.WorkerID.IsZero() && c.SPIFFE == nil {
			return errors.New("spiffe_id requires SPIFFE proxy mode")
		}
		key, ok := canonicalAddr(n.Address)
		if !ok {
			return fmt.Errorf("expected shm://NAME or remote IP:port, got %q", n.Address)
		}
		if local.Valid(n.Address) && n.Capacity > 32 {
			return fmt.Errorf("shared memory capacity exceeds 32 for %q", key)
		}
		key = strings.TrimPrefix(key, "https://")
		if key == c.Listen || seen[key] || n.Capacity < 1 || n.Capacity > 4096 {
			return fmt.Errorf("invalid or duplicate node %q or capacity outside 1..4096", n.Address)
		}
		seen[key] = true
	}
	if c.HeartbeatTTLMS < 0 || c.HeartbeatTTLMS > 300000 {
		return errors.New("heartbeat_ttl_ms must be between 0 and 300000")
	}
	if c.LeaseGraceMS != 0 && (c.LeaseGraceMS < defaultPeriodicMS || c.LeaseGraceMS > 60000) {
		return errors.New("lease_grace_ms must be 0 (default 5000) or between 5000 and 60000")
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return errors.New("tls_cert and tls_key must both be set")
	}
	if c.TLSClientCA != "" && c.TLSCert == "" {
		return errors.New("tls_client_ca requires tls_cert and tls_key")
	}
	if c.TLSCert != "" && local.Valid(c.Listen) {
		return errors.New("tls_cert cannot be used with shm:// listen")
	}
	return nil
}

type scheduler struct {
	invocations  chan struct{}
	revoked      atomic.Pointer[revocations]
	audit        *journal
	mu           sync.Mutex
	listen       string
	authToken    string
	heartbeatTTL time.Duration
	restartUntil time.Time // previous process may have issued a full-length placement
	nodes        []*node
	nextLease    int
	client       *http.Client
}

var validName = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

func processMetrics(w http.ResponseWriter, _ *http.Request) {
	cpu, peak, err := usage.Read()
	if err != nil {
		http.Error(w, "process counters unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintf(w, "was_process_cpu_seconds_total{role=\"scheduler\"} %.6f\nwas_process_peak_rss_bytes{role=\"scheduler\"} %d\n", cpu, peak)
}

func runScheduler(configPath string) error {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return err
	}
	var c config
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&c); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("unexpected data after configuration")
	}
	c.Listen, err = local.Resolve(c.Listen)
	if err != nil {
		return err
	}
	for i := range c.Nodes {
		c.Nodes[i].Address, err = local.Resolve(c.Nodes[i].Address)
		if err != nil {
			return err
		}
	}
	if err = c.validate(); err != nil {
		return err
	}
	nodes := make([]*node, len(c.Nodes))
	for i := range c.Nodes {
		n := c.Nodes[i]
		if canon, ok := canonicalAddr(n.Address); ok {
			n.Address = canon
		}
		nodes[i] = &n
	}
	listenKey := c.Listen
	if ap, err := netip.ParseAddrPort(c.Listen); err == nil {
		listenKey = ap.String()
	}
	authToken := c.AuthToken
	if authToken == "" {
		authToken = os.Getenv("WAS_AUTH_TOKEN")
	}
	adminToken := c.AdminToken
	if adminToken == "" {
		adminToken = os.Getenv("WAS_ADMIN_TOKEN")
	}
	var allowed permissions
	var operators *operatorPolicy
	if c.Operator != nil {
		operators, err = c.operatorPolicy(authToken, adminToken)
		if err != nil {
			return err
		}
	} else if c.SPIFFE != nil {
		if authToken != "" || adminToken != "" {
			return errors.New("SPIFFE cannot use bearer tokens")
		}
		allowed, err = c.permissions()
		if err != nil {
			return err
		}
	} else if !local.Valid(c.Listen) {
		if authToken == "" && adminToken == "" && !c.AllowAnonymous {
			return errors.New("remote listener requires credentials or explicit allow_anonymous")
		}
		if (authToken != "" || adminToken != "") && c.TLSCert == "" {
			return errors.New("remote bearer authentication requires TLS")
		}
		if authToken != "" && authToken == adminToken {
			return errors.New("data and admin credentials must differ")
		}
	}
	ttl := defaultHeartbeatTTL
	if c.HeartbeatTTLMS > 0 {
		ttl = time.Duration(c.HeartbeatTTLMS) * time.Millisecond
	}
	remoteTr, err := local.NewRemoteTransport(64)
	if err != nil {
		return err
	}
	s := scheduler{listen: listenKey, authToken: authToken, heartbeatTTL: ttl,
		restartUntil: time.Now().Add(defaultLeaseMS * time.Millisecond), nodes: nodes, client: &http.Client{
			Transport:     local.NewTransport(remoteTr),
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}}
	defer s.client.CloseIdleConnections()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /invoke/{name}", s.invoke)
	mux.HandleFunc("POST /invoke/{name}/build/{build}", s.invoke)
	mux.HandleFunc("POST /raw/{name}", s.raw)
	mux.HandleFunc("POST /raw/{name}/build/{build}", s.raw)
	mux.HandleFunc("GET /place/{name}", s.place)
	mux.HandleFunc("GET /place/{name}/build/{build}", s.place)
	mux.HandleFunc("GET /nodes", s.listNodes)
	mux.HandleFunc("POST /nodes/register", s.registerNode)
	mux.HandleFunc("POST /nodes/drain", s.drainNode)
	mux.HandleFunc("POST /nodes/remove", s.removeNode)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") })
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if local.Valid(c.Listen) {
		registerPeriodic(mux, c.LeaseGraceMS)
		// Diagnostic counters are only exposed on the local operator socket.
		mux.HandleFunc("GET /metrics", processMetrics)
		return local.Serve(ctx, c.Listen, mux)
	}
	var tlsCfg *tls.Config
	var handler http.Handler
	if c.SPIFFE != nil {
		if c.SPIFFE.AuditDB != "" {
			s.audit, err = openJournal(c.SPIFFE.AuditDB, c.SPIFFE.ID)
			if err != nil {
				return err
			}
			defer s.audit.db.Close()
		}
		source, err := identity.Open(ctx, c.SPIFFE.ID)
		if err != nil {
			return err
		}
		defer source.Close()
		if path := c.SPIFFE.RevocationsFile; path != "" {
			if err := s.watchRevocations(ctx, path, c.SPIFFE.ID); err != nil {
				return err
			}
		}
		tlsCfg, mux = s.workloadRoutes(source, allowed)
		handler = s.workerControl(source, allowed, wrapRemoteAuth(mux, "", ""))
	} else if c.TLSCert != "" {
		tlsCfg, err = auth.ServerTLS(c.TLSCert, c.TLSKey, c.TLSClientCA)
		if err != nil {
			return err
		}
		if operators != nil {
			s.audit, err = openJournal(c.Operator.AuditDB, operatorTenant(c.Operator.Tenant))
			if err != nil {
				return err
			}
			defer s.audit.db.Close()
			handler = s.operatorRoutes(operators)
		}
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		return err
	}
	// Bound sockets before the TLS handshake. Keep the TLS connection as the
	// outermost type so net/http can still verify the client's identity.
	var files syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &files); err != nil {
		listener.Close()
		return fmt.Errorf("read file descriptor limit: %w", err)
	}
	listener = netutil.LimitListener(listener, connectionLimit(files.Cur))
	s.invocations = make(chan struct{}, 256)
	if tlsCfg != nil {
		listener = tls.NewListener(listener, tlsCfg)
		log.Print("listening with TLS 1.3 on ", listener.Addr())
	} else {
		log.Print("listening on ", listener.Addr())
	}
	if handler == nil {
		registerPeriodic(mux, c.LeaseGraceMS)
		handler = wrapRemoteAuth(mux, authToken, adminToken)
	}
	server := http.Server{
		Handler:           handler,
		MaxHeaderBytes:    16 << 10,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       3 * time.Second,
		WriteTimeout:      8 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	if c.SPIFFE != nil {
		server.ConnContext = peerContext
	}
	shutDone := make(chan struct{})
	go func() {
		defer close(shutDone)
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutCtx)
	}()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-shutDone
	return nil
}

func wrapRemoteAuth(next http.Handler, authToken, adminToken string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !local.Remote(r.RemoteAddr) {
			http.Error(w, "use shared memory for local requests", 403)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/health" {
			next.ServeHTTP(w, r)
			return
		}
		isAdmin := r.Method == http.MethodPost && (strings.HasPrefix(r.URL.Path, "/nodes/") || strings.HasPrefix(r.URL.Path, "/leases/"))
		if isAdmin {
			if adminToken == "" {
				http.Error(w, "remote management disabled", 403)
				return
			}
			if !auth.Require(w, r, adminToken) {
				return
			}
		} else if (authToken != "" || adminToken != "") && !auth.Require(w, r, authToken, adminToken) {
			return
		}
		next.ServeHTTP(w, r)
	})
}

func main() {
	log.SetFlags(0)
	app := &cli.App{
		Name: "was-scheduler", Usage: "Run the experimental placement service", ArgsUsage: "CONFIG.json",
		Commands: []*cli.Command{auditExportCommand()},
		Action: func(c *cli.Context) error {
			if c.NArg() != 1 {
				return fmt.Errorf("expected CONFIG.json")
			}
			return runScheduler(c.Args().First())
		},
	}
	if err := app.Run(os.Args); err != nil {
		log.Fatal(err)
	}
}
