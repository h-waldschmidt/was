package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/mtls"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"

	"was/control/internal/local"
)

// One listener and its private IPC workers form one tenant. Never infer the
// tenant or the caller's identity from a request header.
type spiffeConfig struct {
	RevocationsFile string      `json:"revocations_file"`
	MaxInFlight     *int        `json:"max_in_flight"`
	AuditDB         string      `json:"audit_db"`
	ID              spiffeid.ID `json:"id"`
	Grants          []grant     `json:"grants"`
}

type grant struct {
	MaxInFlight *int        `json:"max_in_flight"`
	Client      spiffeid.ID `json:"client"`
	Invoke      []string    `json:"invoke"`
	Submit      []string    `json:"submit"`
	Jobs        []string    `json:"jobs"`
	Traces      []string    `json:"traces"`
	Deploy      []string    `json:"deploy"`
	Delete      []string    `json:"delete"`
}

type action string

const (
	invokeAction action = "invoke"
	submitAction action = "submit"
	jobsAction   action = "jobs"
	tracesAction action = "traces"
	deployAction action = "deploy"
	deleteAction action = "delete"
)

func (op action) isRead() bool { return op == jobsAction || op == tracesAction }

type permissions map[spiffeid.ID]*clientPolicy

type clientPolicy struct {
	jobOwner string
	worker   string
	actions  map[action]map[string]bool
	tenant   chan struct{}
	caller   chan struct{}
}

// Acquire the narrower quota first. Never wait for capacity or retain a
// caller slot when the tenant is full.
func (p *clientPolicy) acquire() bool {
	if p.caller != nil {
		select {
		case p.caller <- struct{}{}:
		default:
			return false
		}
	}
	select {
	case p.tenant <- struct{}{}:
		return true
	default:
		if p.caller != nil {
			<-p.caller
		}
		return false
	}
}

func (p *clientPolicy) release() {
	<-p.tenant
	if p.caller != nil {
		<-p.caller
	}
}

func (c config) permissions() (permissions, error) {
	p := c.SPIFFE
	if local.Valid(c.Listen) || c.AllowAnonymous || c.TLSCert != "" || c.TLSKey != "" || c.TLSClientCA != "" || c.AuthToken != "" || c.AdminToken != "" {
		return nil, errors.New("SPIFFE requires a network listener without anonymous, file TLS or bearer authentication")
	}
	if len(c.Nodes) == 0 || p.ID.IsZero() || len(p.Grants) == 0 {
		return nil, errors.New("SPIFFE requires a proxy ID, private workers and grants")
	}
	capacity := 0
	for _, n := range c.Nodes {
		capacity += n.Capacity
		if !local.Valid(n.Address) {
			return nil, errors.New("SPIFFE requires private shm:// workers")
		}
	}
	if p.MaxInFlight != nil {
		if *p.MaxInFlight < 1 || *p.MaxInFlight > capacity {
			return nil, fmt.Errorf("tenant max_in_flight must be between 1 and %d", capacity)
		}
		capacity = *p.MaxInFlight
	}
	tenant := make(chan struct{}, capacity)
	allowed := make(permissions, len(p.Grants))
	for _, n := range c.Nodes {
		if n.WorkerID.IsZero() || n.WorkerID == p.ID || allowed[n.WorkerID] != nil {
			return nil, errors.New("each worker needs a distinct SPIFFE ID")
		}
		allowed[n.WorkerID] = &clientPolicy{worker: strings.TrimPrefix(n.Address, "shm://"), tenant: make(chan struct{}, 1)}
	}
	if c.HeartbeatTTLMS != 0 && c.HeartbeatTTLMS < 1000 {
		return nil, errors.New("SPIFFE registration requires heartbeat_ttl_ms of at least 1000")
	}
	for _, g := range p.Grants {
		if g.Client.IsZero() || g.Client == p.ID || allowed[g.Client] != nil {
			return nil, errors.New("each SPIFFE grant requires a distinct client")
		}
		if (len(g.Deploy) > 0 || len(g.Delete) > 0) && p.AuditDB == "" {
			return nil, errors.New("SPIFFE deployment and deletion require audit_db")
		}
		actions := make(map[action]map[string]bool)
		for op, functions := range map[action][]string{
			invokeAction: g.Invoke, submitAction: g.Submit, jobsAction: g.Jobs, tracesAction: g.Traces, deployAction: g.Deploy, deleteAction: g.Delete,
		} {
			if len(functions) == 0 {
				continue
			}
			names := make(map[string]bool, len(functions))
			for _, name := range functions {
				if !validName.MatchString(name) || name == "." || name == ".." || names[name] {
					return nil, fmt.Errorf("invalid or duplicate SPIFFE function %q", name)
				}
				names[name] = true
			}
			actions[op] = names
		}
		if len(actions) == 0 {
			return nil, errors.New("empty SPIFFE grant")
		}
		policy := &clientPolicy{jobOwner: base64.RawURLEncoding.EncodeToString([]byte(g.Client.String())), actions: actions, tenant: tenant}
		if g.MaxInFlight != nil {
			limit := *g.MaxInFlight
			if limit < 1 || limit > capacity {
				return nil, fmt.Errorf("client max_in_flight must be between 1 and %d", capacity)
			}
			if limit < capacity {
				policy.caller = make(chan struct{}, limit)
			}
		}
		allowed[g.Client] = policy
	}
	return allowed, nil
}

type peerKey struct{}

// HTTP/1.1 connections process one request at a time. Revalidate on trust
// bundle replacement and never retain permissions beyond chain expiry.
type peer struct {
	session
	serverExpiry time.Time
	bundle       *x509bundle.Bundle
	localLeaf    *x509.Certificate
	expires      time.Time
}

func peerContext(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, peerKey{}, new(peer))
}

func (p *peer) verified(state *tls.ConnectionState, source mtls.Source) bool {
	if state == nil || len(state.PeerCertificates) == 0 {
		return false
	}
	own, err := source.GetX509SVID()
	if err != nil {
		return false
	}
	if p.bundle != nil && p.localLeaf == own.Certificates[0] {
		bundle, err := source.GetX509BundleForTrustDomain(p.id.TrustDomain())
		if err != nil {
			return false
		}
		if bundle == p.bundle && time.Now().Before(p.expires) {
			return true
		}
	}
	_, localChains, err := x509svid.Verify(own.Certificates, source)
	if err != nil {
		return false
	}
	id, err := x509svid.IDFromCert(state.PeerCertificates[0])
	if err != nil {
		return false
	}
	bundle, err := source.GetX509BundleForTrustDomain(id.TrustDomain())
	if err != nil {
		return false
	}
	_, chains, err := x509svid.Verify(state.PeerCertificates, bundle)
	if err != nil {
		return false
	}
	expiry := p.serverExpiry
	if !time.Now().Before(expiry) {
		return false
	}
	for _, chain := range [][]*x509.Certificate{chains[0], localChains[0]} {
		for _, cert := range chain {
			if cert.NotAfter.Before(expiry) {
				expiry = cert.NotAfter
			}
		}
	}
	p.leaf = sha256.Sum256(state.PeerCertificates[0].Raw)
	p.localLeaf = own.Certificates[0]
	p.id, p.bundle, p.expires = id, bundle, expiry
	return true
}

func (s *scheduler) workloadRoutes(source mtls.Source, allowed permissions) (*tls.Config, *http.ServeMux) {
	ids := make([]spiffeid.ID, 0, len(allowed))
	for id := range allowed {
		ids = append(ids, id)
	}
	cfg := tlsconfig.MTLSServerConfig(source, source, s.authorizePeer(tlsconfig.AuthorizeOneOf(ids...)))
	s.bindServerLeaf(cfg)
	cfg.MinVersion = tls.VersionTLS13
	cfg.SessionTicketsDisabled = true
	mux := http.NewServeMux()
	register := func(pattern string, op action, handler http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			p, _ := r.Context().Value(peerKey{}).(*peer)
			if p == nil || !p.verified(r.TLS, source) || s.revoked.Load().denies(p.session) {
				http.Error(w, "operation forbidden", 403)
				return
			}
			policy := allowed[p.id]
			if policy == nil || policy.worker != "" {
				http.Error(w, "operation forbidden", 403)
				return
			}
			// Admit before reading the body or queuing any database work.
			if !policy.acquire() {
				w.Header().Set("Was-Admission", "rejected")
				if r.ContentLength != 0 {
					w.Header().Set("Connection", "close")
				}
				http.Error(w, "request concurrency limit reached", http.StatusServiceUnavailable)
				return
			}
			defer policy.release()
			authorized := policy.actions[op][r.PathValue("name")]
			if authorized && (op == submitAction || op == jobsAction) {
				// Private IPC uses a single path segment derived exclusively
				// from the authenticated grant, never a caller-supplied field.
				r.SetPathValue("jobOwner", policy.jobOwner)
			}
			if op == deployAction || op == deleteAction || (op.isRead() && s.audit != nil) {
				s.auditedRequest(w, r, p.id, op, authorized)
				return
			}
			if !authorized {
				http.Error(w, "operation forbidden", http.StatusForbidden)
				return
			}
			handler(w, r)
		})
	}
	register("POST /invoke/{name}", invokeAction, s.invoke)
	register("POST /invoke/{name}/build/{build}", invokeAction, s.invoke)
	register("POST /raw/{name}", invokeAction, s.raw)
	register("POST /raw/{name}/build/{build}", invokeAction, s.raw)
	register("POST /workers/{worker}/async/{name}", submitAction, s.workerRequest)
	register("GET /workers/{worker}/jobs/{name}/{id}", jobsAction, s.workerRequest)
	register("GET /workers/{worker}/traces/{name}", tracesAction, s.workerRequest)
	register("POST /workers/{worker}/functions/{name}", deployAction, s.workerRequest)
	register("DELETE /workers/{worker}/functions/{name}", deleteAction, s.workerRequest)
	return cfg, mux
}

// Worker-local state never fails over. Only forward validated path segments
// to one of the statically configured private IPC endpoints.
func (s *scheduler) workerRequest(w http.ResponseWriter, r *http.Request) {
	s.workerReply(w, r).write(w)
}

func (s *scheduler) workerReply(w http.ResponseWriter, r *http.Request) proxyReply {
	worker := r.PathValue("worker")
	target := "shm://" + worker
	if !local.Valid(target) {
		return proxyReply{status: 400, message: "invalid worker"}
	}
	// The function name was checked against the grant. Reject path separators
	// and dot segments in the remaining wildcard before rebuilding the URL.
	if id := r.PathValue("id"); id != "" && (!validName.MatchString(id) || id == "." || id == "..") {
		return proxyReply{status: 400, message: "invalid job ID"}
	}
	path := strings.TrimPrefix(r.URL.Path, "/workers/"+worker)
	if r.PathValue("id") != "" && r.URL.RawQuery != "" {
		// Forward only a bounded wait, never an arbitrary query into IPC.
		value, ok := strings.CutPrefix(r.URL.RawQuery, "wait_ms=")
		ms, err := strconv.ParseUint(value, 10, 16)
		if !ok || err != nil || ms > 1000 {
			return proxyReply{status: 400, message: "expected wait_ms=0..1000"}
		}
		path += "?wait_ms=" + strconv.FormatUint(ms, 10)
	}
	if owner := r.PathValue("jobOwner"); owner != "" {
		path = "/clients/" + owner + path
	}
	return s.forward(w, r, target, path, "application/json", 512<<10, 4<<20)
}
