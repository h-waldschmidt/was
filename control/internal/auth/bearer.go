// Package auth applies WAS role policy to opaque bearer credentials.
package auth

import (
	"crypto/subtle"
	"net/http"

	"github.com/golang-jwt/jwt/v5/request"
)

// Require authenticates a single Authorization header. An empty role never
// grants access. Callers explicitly select public routes before calling Require.
func Require(w http.ResponseWriter, r *http.Request, allowed ...string) bool {
	token, err := (request.BearerExtractor{}).ExtractToken(r)
	if err == nil && len(r.Header.Values("Authorization")) == 1 && token != "" {
		valid := 0
		for _, secret := range allowed {
			valid |= subtle.ConstantTimeCompare([]byte(token), []byte(secret))
		}
		if valid == 1 {
			return true
		}
	}
	w.Header().Set("WWW-Authenticate", `Bearer realm="was"`)
	http.Error(w, "missing or invalid bearer token", http.StatusUnauthorized)
	return false
}
