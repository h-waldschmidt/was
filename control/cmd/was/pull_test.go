package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPullWasmHTTPSAndOCI(t *testing.T) {
	validWasm := append([]byte(nil), coreModuleV1Header...)
	sum := sha256.Sum256(validWasm)
	digest := "sha256:" + hex.EncodeToString(sum[:])

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/mod.wasm":
			w.Write(validWasm)
		case "/component.wasm":
			w.Write(componentHeader)
		case "/bad.bin":
			w.Write([]byte("not-wasm"))
		case "/v2/team/fn/manifests/v1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"layers": []map[string]any{
					{"mediaType": "application/vnd.wasm.content.layer.v1+wasm", "digest": digest, "size": len(validWasm)},
				},
			})
		case "/v2/team/fn/blobs/" + digest:
			w.Write(validWasm)
		case "/v2/team/tampered/manifests/v1":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"layers": []map[string]any{
					{"mediaType": "application/vnd.wasm.content.layer.v1+wasm", "digest": "sha256:" + strings.Repeat("0", 64)},
				},
			})
		case "/v2/team/tampered/blobs/sha256:" + strings.Repeat("0", 64):
			w.Write(validWasm)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	// 1) Direct HTTPS pull
	out1 := filepath.Join(dir, "direct.wasm")
	n, err := pullWasm(srv.Client(), srv.URL+"/mod.wasm", out1)
	if err != nil || n != len(validWasm) {
		t.Fatalf("direct HTTPS pull failed: n=%d err=%v", n, err)
	}
	if _, err := os.Stat(out1); err != nil {
		t.Fatal(err)
	}

	if _, err := pullWasm(srv.Client(), srv.URL+"/component.wasm", filepath.Join(dir, "component.wasm")); err != nil {
		t.Fatal(err)
	}
	// 2) Reject non-Wasm artifact
	if _, err := pullWasm(srv.Client(), srv.URL+"/bad.bin", filepath.Join(dir, "bad.wasm")); err == nil {
		t.Fatal("accepted non-wasm payload")
	}

	// 3) OCI v2 manifest + verified sha256 blob pull
	host := strings.TrimPrefix(srv.URL, "https://")
	out2 := filepath.Join(dir, "oci.wasm")
	n2, err := pullWasm(srv.Client(), "oci://"+host+"/team/fn:v1", out2)
	if err != nil || n2 != len(validWasm) {
		t.Fatalf("OCI pull failed: n=%d err=%v", n2, err)
	}

	// 4) Reject tampered OCI blob with sha256 mismatch
	if _, err := pullWasm(srv.Client(), "oci://"+host+"/team/tampered:v1", filepath.Join(dir, "tampered.wasm")); err == nil {
		t.Fatal("accepted tampered OCI blob")
	}
}

func TestPullReplacesDestinationAtomically(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Write(coreModuleV1Header)
	}))
	defer srv.Close()
	dir := t.TempDir()
	previous := filepath.Join(dir, "old.wasm")
	dst := filepath.Join(dir, "current.wasm")
	if err := os.WriteFile(previous, []byte("previous"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(previous, dst); err != nil {
		t.Fatal(err)
	}
	if _, err := pullWasm(srv.Client(), srv.URL, dst); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{previous: "previous", dst: string(coreModuleV1Header)} {
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v", path, got, err)
		}
	}
}
