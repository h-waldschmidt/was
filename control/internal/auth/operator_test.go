package auth

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v5"
)

func TestOperatorVerifier(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	k := jose.JSONWebKey{Key: &key.PublicKey, KeyID: "current", Use: "sig", Algorithm: "RS256"}
	file := filepath.Join(t.TempDir(), "keys.json")
	write := func(keys ...jose.JSONWebKey) {
		b, err := json.Marshal(jose.JSONWebKeySet{Keys: keys})
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(file, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	const issuer = "https://login.example.org/team"
	open := func() (*OperatorVerifier, error) { return NewOperatorVerifier(issuer, "api", "console", file) }
	write(k, k)
	if _, err := open(); err == nil {
		t.Fatal("duplicate key IDs accepted")
	}
	private := k
	private.Key = key
	write(private)
	if _, err := open(); err == nil {
		t.Fatal("private key accepted")
	}
	write(k)
	if _, err := NewOperatorVerifier("http://insecure", "api", "console", file); err == nil {
		t.Fatal("insecure issuer")
	}
	v, err := open()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	for _, tc := range []struct {
		field string
		value any
	}{
		{"", nil}, {"iss", "https://login.example.org"}, {"aud", "wrong"}, {"aud", []string{"api", "other"}},
		{"client_id", "other"}, {"jti", ""}, {"iat", nil}, {"iat", now + 60}, {"exp", now - 1}, {"exp", nil},
		{"nbf", now + 60}, {"exp", now + 3600}, {"sub", ""}, {"sub", "alice\n"}, {"typ", "JWT"},
		{"kid", "absent"}, {"duplicate", true}, {"signature", true},
	} {
		claims := jwt.MapClaims{"sub": "alice#1", "jti": "session", "iss": issuer, "client_id": "console",
			"aud": "api", "iat": now - 2, "exp": now + 120, "scope": "openid was:deploy"}
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		token.Header["typ"] = "at+jwt"
		token.Header["kid"] = "current"
		switch tc.field {
		case "typ", "kid":
			token.Header[tc.field] = tc.value
		case "", "signature", "duplicate":
		default:
			claims[tc.field] = tc.value
		}
		raw, err := token.SignedString(key)
		if err != nil {
			t.Fatal(err)
		}
		if tc.field == "signature" {
			raw = raw[:len(raw)-6] + "AAAAAA"
		}
		req := httptest.NewRequest("POST", "/", nil)
		req.Header.Set("Authorization", "Bearer "+raw)
		if tc.field == "duplicate" {
			req.Header.Add("Authorization", "Bearer "+raw)
		}
		op, ok := v.Verify(req)
		if ok != (tc.field == "") {
			t.Errorf("accepted=%v for %q %v", ok, tc.field, tc.value)
		}
		if ok && (op.String() != "oidc:"+issuer+"#alice%231" || !op.Allows("was:deploy") || op.Allows("was:delete")) {
			t.Fatalf("unexpected identity or permissions: %v", op)
		}
	}
}
