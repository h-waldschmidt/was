package main

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v5"
)

func TestOperatorRoutes(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "issuer"}}})
	if err != nil {
		t.Fatal(err)
	}
	o := &operatorConfig{Tenant: "east", Issuer: "https://login.example.org", ClientID: "console", JWKS: filepath.Join(t.TempDir(), "keys.json"),
		AuditDB: auditPath(t), Grants: []operatorGrant{{Subject: "41", Worker: "worker", Deploy: []string{"demo"}, Delete: []string{"retired"}}}}
	if err := os.WriteFile(o.JWKS, keys, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := config{Operator: o, Listen: "192.0.2.1:443", TLSCert: "cert", TLSKey: "key", Nodes: []node{{Address: "shm://worker", Capacity: 1}}}
	for _, change := range []func(*config){
		func(c *config) { c.TLSCert = "" },
		func(c *config) { c.AllowAnonymous = true },
		func(c *config) { c.SPIFFE = &spiffeConfig{} },
		func(c *config) { c.Listen = "shm://network" },
		func(c *config) { c.Nodes = []node{{Address: "192.0.2.2:8080"}} },
		func(c *config) { c.Nodes = nil },
		func(c *config) { c.Operator.AuditDB = "" },
		func(c *config) { c.Operator.Grants = append(c.Operator.Grants, c.Operator.Grants[0]) },
	} {
		copy := cfg
		ops := *o
		copy.Operator = &ops
		change(&copy)
		if _, err := copy.operatorPolicy("", ""); err == nil {
			t.Fatal("unsafe operator configuration")
		}
	}
	if _, err := cfg.operatorPolicy("", "admin"); err == nil {
		t.Fatal("shared admin token accepted")
	}
	p, err := cfg.operatorPolicy("", "")
	if err != nil {
		t.Fatal(err)
	}
	j, err := openJournal(o.AuditDB, operatorTenant(o.Tenant))
	if err != nil {
		t.Fatal(err)
	}
	defer j.db.Close()
	calls := 0
	backend := transport(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Header.Get("Authorization") != "" || r.URL.Host != "worker" || !strings.HasPrefix(r.URL.Path, "/functions/") {
			t.Fatal("bad forwarding")
		}
		var pending int
		if err := j.db.QueryRow("SELECT count(*) FROM audit_events WHERE outcome='unknown'").Scan(&pending); err != nil || pending != 1 {
			t.Fatal("missing durable decision")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	s := scheduler{audit: j, nodes: []*node{&cfg.Nodes[0]}, client: &http.Client{Transport: backend}}
	handler := s.operatorRoutes(p)
	token := func(subject, scope, tenant string) string {
		now := time.Now().Unix()
		tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{"sub": subject, "iss": o.Issuer, "client_id": o.ClientID,
			"jti": "session", "iat": now - 1, "exp": now + 300, "aud": "urn:was:operator:" + tenant, "scope": scope})
		tok.Header["typ"] = "at+jwt"
		tok.Header["kid"] = "issuer"
		signed, err := tok.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	valid := token("41", "was:deploy was:delete", "east")
	const path = "/workers/worker/functions/demo"
	for _, test := range []struct {
		method, path, token string
		want                int
	}{
		{"POST", path, valid, 200},
		{"DELETE", "/workers/worker/functions/retired", valid, 200},
		{"DELETE", path, valid, 403},
		{"POST", path, token("41", "was:delete", "east"), 403},
		{"POST", path, token("42", "was:deploy", "east"), 403},
		{"POST", path, token("41", "was:deploy", "west"), 401},
		{"POST", path, "shared-admin", 401},
		{"POST", path + "?x=1", valid, 403},
		{"POST", "/workers/other/functions/demo", valid, 403},
		{"POST", "/invoke/demo", valid, 404},
		{"POST", "/nodes/register", valid, 404},
	} {
		req := httptest.NewRequest(test.method, test.path, nil)
		req.Header.Set("Authorization", "Bearer "+test.token)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != test.want {
			t.Fatalf("%s %s got %d expected %d", test.method, test.path, w.Code, test.want)
		}
		if test.want == 200 || test.want == 403 {
			var proxy, actor, outcome string
			err := j.db.QueryRow("SELECT proxy,caller,outcome FROM audit_events WHERE id=?", w.Header().Get("Was-Audit-Id")).Scan(&proxy, &actor, &outcome)
			if err != nil || proxy != "urn:was:operator:east" || !strings.HasPrefix(actor, "oidc:https://login.example.org#4") ||
				(outcome == "applied") != (test.want == 200) || (outcome == "denied") != (test.want == 403) {
				t.Fatalf("audit result %q %q %q: %v", proxy, actor, outcome, err)
			}
		}
	}
	if calls != 2 {
		t.Fatalf("unexpected backend traffic %d", calls)
	}
}
