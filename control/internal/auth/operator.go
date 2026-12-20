package auth

import (
	"crypto/rsa"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/golang-jwt/jwt/v5/request"
)

// OperatorVerifier trusts only provisioned public keys from one OIDC issuer.
// The token cannot direct key lookup to a network address.
type OperatorVerifier struct {
	issuer, audience, client string
	keys                     map[string]*rsa.PublicKey
}

func NewOperatorVerifier(issuer, audience, client, jwksFile string) (*OperatorVerifier, error) {
	u, err := url.Parse(issuer)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(issuer, "?#") ||
		audience == "" || client == "" || jwksFile == "" {
		return nil, errors.New("expected HTTPS issuer, audience, client ID and JWKS file")
	}
	data, err := os.ReadFile(jwksFile)
	if err != nil {
		return nil, err
	}
	var set jose.JSONWebKeySet
	if json.Unmarshal(data, &set) != nil || len(set.Keys) == 0 || len(set.Keys) > 64 {
		return nil, errors.New("expected a JWKS containing 1..64 public signing keys")
	}
	v := &OperatorVerifier{issuer: issuer, audience: audience, client: client, keys: make(map[string]*rsa.PublicKey)}
	for _, k := range set.Keys {
		key, ok := k.Key.(*rsa.PublicKey)
		if !ok || !k.Valid() || key.N.BitLen() < 2048 || k.KeyID == "" || v.keys[k.KeyID] != nil ||
			(k.Use != "" && k.Use != "sig") || (k.Algorithm != "" && k.Algorithm != "RS256") {
			return nil, errors.New("expected unique key IDs and RS256 public signing keys of at least 2048 bits")
		}
		v.keys[k.KeyID] = key
	}
	return v, nil
}

type Operator struct {
	Subject string
	issuer  string
	scopes  []string
}

func (op Operator) String() string {
	return "oidc:" + op.issuer + "#" + url.PathEscape(op.Subject)
}

func (op Operator) Allows(scope string) bool {
	for _, s := range op.scopes {
		if s == scope {
			return true
		}
	}
	return false
}

func ValidSubject(subject string) bool {
	return subject != "" && len(subject) <= 255 && strings.IndexFunc(subject, unicode.IsControl) == -1 && strings.TrimSpace(subject) == subject
}

// Verify an RFC 9068 access token. ID tokens are never API credentials.
func (v *OperatorVerifier) Verify(r *http.Request) (Operator, bool) {
	if len(r.Header.Values("Authorization")) != 1 {
		return Operator{}, false
	}
	raw, err := (request.BearerExtractor{}).ExtractToken(r)
	if err != nil || len(raw) > 8192 {
		return Operator{}, false
	}
	token, err := jwt.ParseSigned(raw, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil || len(token.Headers) != 1 {
		return Operator{}, false
	}
	header := token.Headers[0]
	typ, _ := header.ExtraHeaders[jose.HeaderType].(string)
	key := v.keys[header.KeyID]
	if key == nil || (!strings.EqualFold(typ, "at+jwt") && !strings.EqualFold(typ, "application/at+jwt")) {
		return Operator{}, false
	}
	var claims jwt.Claims
	var access struct {
		Client string `json:"client_id"`
		Scope  string `json:"scope"`
	}
	if token.Claims(key, &claims, &access) != nil {
		return Operator{}, false
	}
	now := time.Now()
	expected := jwt.Expected{Issuer: v.issuer, AnyAudience: jwt.Audience{v.audience}, Time: now}
	if claims.ValidateWithLeeway(expected, 0) != nil || len(claims.Audience) != 1 ||
		!ValidSubject(claims.Subject) || claims.ID == "" || access.Client != v.client ||
		claims.IssuedAt == nil || claims.Expiry == nil || !now.Before(claims.Expiry.Time()) ||
		claims.Expiry.Time().Sub(claims.IssuedAt.Time()) > 15*time.Minute {
		return Operator{}, false
	}
	return Operator{Subject: claims.Subject, issuer: claims.Issuer, scopes: strings.Split(access.Scope, " ")}, true
}
