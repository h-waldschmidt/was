// Issue short-lived test credentials for one disposable operator listener.
// The signing key never leaves this process.
package main

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"os"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v5"
)

func main() {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	token := func(scope, id string) string {
		now := time.Now().Unix()
		t := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss": "https://login.example.org/team", "sub": "user-41", "aud": "urn:was:operator:east",
			"client_id": "console", "iat": now - 5, "exp": now + 120, "jti": id, "scope": scope,
		})
		t.Header["kid"] = "test"
		t.Header["typ"] = "at+jwt"
		signed, err := t.SignedString(key)
		if err != nil {
			panic(err)
		}
		return signed
	}
	err = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"jwks":   jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "test"}}},
		"deploy": token("was:deploy", "1"), "delete": token("was:delete", "2"),
	})
	if err != nil {
		panic(err)
	}
}
