package main

import (
	"errors"
	"net/http"
	"strings"

	"was/control/internal/auth"
	"was/control/internal/local"
)

type operatorConfig struct {
	Tenant   string          `json:"tenant"`
	Issuer   string          `json:"issuer"`
	ClientID string          `json:"client_id"`
	JWKS     string          `json:"jwks_file"`
	AuditDB  string          `json:"audit_db"`
	Grants   []operatorGrant `json:"grants"`
}

type operatorGrant struct {
	Subject string   `json:"subject"`
	Worker  string   `json:"worker"`
	Deploy  []string `json:"deploy"`
	Delete  []string `json:"delete"`
}

type operatorTenant string

func (t operatorTenant) String() string { return "urn:was:operator:" + string(t) }

type operatorAccess struct {
	subject, worker, function string
	op                        action
}

type operatorPolicy struct {
	verifier *auth.OperatorVerifier
	grants   map[operatorAccess]bool
}

func (c config) operatorPolicy(token, admin string) (*operatorPolicy, error) {
	o := c.Operator
	if c.SPIFFE != nil || c.AllowAnonymous || token != "" || admin != "" || c.TLSCert == "" || c.TLSKey == "" || local.Valid(c.Listen) {
		return nil, errors.New("operator mode requires dedicated HTTPS without workload, shared token or anonymous access")
	}
	if !validName.MatchString(o.Tenant) || o.Tenant == "." || o.Tenant == ".." || o.AuditDB == "" || len(o.Grants) == 0 || len(o.Grants) > 1024 {
		return nil, errors.New("operator mode requires a tenant, audit_db and 1..1024 grants")
	}
	workers := make(map[string]bool)
	for _, n := range c.Nodes {
		if !local.Valid(n.Address) {
			return nil, errors.New("operator workers must use private shared memory")
		}
		workers[strings.TrimPrefix(n.Address, "shm://")] = true
	}
	p := &operatorPolicy{grants: make(map[operatorAccess]bool)}
	for _, g := range o.Grants {
		if !auth.ValidSubject(g.Subject) || !workers[g.Worker] || len(g.Deploy)+len(g.Delete) == 0 || len(g.Deploy)+len(g.Delete) > 64 {
			return nil, errors.New("expected an operator subject, configured worker and 1..64 function permissions")
		}
		for op, names := range map[action][]string{deployAction: g.Deploy, deleteAction: g.Delete} {
			for _, name := range names {
				a := operatorAccess{g.Subject, g.Worker, name, op}
				if !validName.MatchString(name) || name == "." || name == ".." || p.grants[a] {
					return nil, errors.New("invalid or duplicate operator function permission")
				}
				p.grants[a] = true
			}
		}
	}
	var err error
	p.verifier, err = auth.NewOperatorVerifier(o.Issuer, operatorTenant(o.Tenant).String(), o.ClientID, o.JWKS)
	if err != nil {
		return nil, err
	}
	return p, nil
}

// Build a separate mux so operator tokens cannot reach the workload, job,
// registration, membership or placement endpoints.
func (s *scheduler) operatorRoutes(policy *operatorPolicy) http.Handler {
	mux := http.NewServeMux()
	register := func(pattern string, op action) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			actor, ok := policy.verifier.Verify(r)
			if !ok {
				w.Header().Set("WWW-Authenticate", `Bearer realm="was-operator"`)
				http.Error(w, "invalid operator credentials", http.StatusUnauthorized)
				return
			}
			access := operatorAccess{actor.Subject, r.PathValue("worker"), r.PathValue("name"), op}
			allowed := policy.grants[access] && actor.Allows("was:"+string(op)) && r.URL.RawQuery == "" && r.URL.RawPath == ""
			s.auditedRequest(w, r, actor, op, allowed)
		})
	}
	register("POST /workers/{worker}/functions/{name}", deployAction)
	register("DELETE /workers/{worker}/functions/{name}", deleteAction)
	return mux
}
