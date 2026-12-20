package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Check the magic and version here. Wasmtime validates the artifact at deployment.
var componentHeader = []byte{0x00, 'a', 's', 'm', 0x0d, 0x00, 0x01, 0x00}
var coreModuleV1Header = []byte{0x00, 'a', 's', 'm', 0x01, 0x00, 0x00, 0x00}

type ociManifest struct {
	Layers []struct {
		MediaType string `json:"mediaType"`
		Digest    string `json:"digest"`
		Size      int64  `json:"size"`
	} `json:"layers"`
}

func defaultPullClient() *http.Client {
	return &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13},
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return errors.New("too many redirects")
			}
			if req.URL.Scheme != "https" {
				return fmt.Errorf("refusing redirect to non-HTTPS scheme %q", req.URL.Scheme)
			}
			if len(via) > 0 && req.URL.Host != via[0].URL.Host {
				req.Header.Del("Authorization")
			}
			return nil
		},
	}
}

// pullWasm fetches a Wasm module from an https:// URL or oci://registry/repo:tag
// reference, verifies Wasm magic bytes (and SHA-256 digest for OCI blobs), and
// writes it to outPath.
func pullWasm(client *http.Client, ref, outPath string) (int, error) {
	if client == nil {
		client = defaultPullClient()
	}
	var data []byte
	var err error
	switch {
	case strings.HasPrefix(ref, "https://"):
		data, err = fetchBounded(client, ref, "", false)
	case strings.HasPrefix(ref, "oci://"):
		data, err = pullOCI(client, strings.TrimPrefix(ref, "oci://"))
	default:
		return 0, fmt.Errorf("unsupported pull reference %q (expected https://... or oci://registry/repo:tag)", ref)
	}
	if err != nil {
		return 0, err
	}
	if !bytes.HasPrefix(data, coreModuleV1Header) && !bytes.HasPrefix(data, componentHeader) {
		return 0, errors.New("unrecognized Wasm module or component header")
	}
	// Publish a complete module atomically, even when replacing a live artifact.
	tmp, err := os.CreateTemp(filepath.Dir(outPath), ".was-pull-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(data)
	if err := errors.Join(writeErr, tmp.Close()); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp.Name(), outPath); err != nil {
		return 0, err
	}
	return len(data), nil
}

func fetchBounded(client *http.Client, url, accept string, useRegistryToken bool) ([]byte, error) {
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	if useRegistryToken {
		if tok := os.Getenv("WAS_REGISTRY_TOKEN"); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s failed: %s", url, resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxDeployWasmBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxDeployWasmBytes {
		return nil, fmt.Errorf("artifact exceeds %d byte limit", maxDeployWasmBytes)
	}
	return data, nil
}

func validOCIPart(s string) bool {
	return s != "" && !strings.ContainsAny(s, " \t\r\n?#") && !strings.Contains(s, "..")
}

func pullOCI(client *http.Client, ref string) ([]byte, error) {
	slash := strings.IndexByte(ref, '/')
	if slash <= 0 || slash == len(ref)-1 {
		return nil, fmt.Errorf("invalid OCI reference %q (expected registry/repo:tag)", ref)
	}
	registry := ref[:slash]
	rest := ref[slash+1:]
	repo, tag, hasTag := strings.Cut(rest, ":")
	if !hasTag || !validOCIPart(registry) || !validOCIPart(repo) || !validOCIPart(tag) || strings.Contains(tag, "/") {
		return nil, fmt.Errorf("invalid OCI reference %q", ref)
	}
	manifestURL := fmt.Sprintf("https://%s/v2/%s/manifests/%s", registry, repo, tag)
	manifestBytes, err := fetchBounded(
		client,
		manifestURL,
		"application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json",
		true,
	)
	if err != nil {
		return nil, err
	}
	var m ociManifest
	if err := json.Unmarshal(manifestBytes, &m); err != nil {
		return nil, fmt.Errorf("invalid OCI manifest: %w", err)
	}
	if len(m.Layers) == 0 {
		return nil, errors.New("OCI manifest has no layers")
	}
	digest := m.Layers[0].Digest
	for _, l := range m.Layers {
		if strings.Contains(l.MediaType, "wasm") {
			digest = l.Digest
			break
		}
	}
	wantHex, ok := strings.CutPrefix(digest, "sha256:")
	if !ok || len(wantHex) != 64 {
		return nil, fmt.Errorf("unsupported OCI layer digest %q", digest)
	}
	if _, err := hex.DecodeString(wantHex); err != nil {
		return nil, fmt.Errorf("invalid hex in OCI layer digest %q", digest)
	}
	blobURL := fmt.Sprintf("https://%s/v2/%s/blobs/%s", registry, repo, digest)
	blob, err := fetchBounded(client, blobURL, "", true)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(blob)
	if !strings.EqualFold(hex.EncodeToString(sum[:]), wantHex) {
		return nil, fmt.Errorf("OCI blob sha256 mismatch for %s", digest)
	}
	return blob, nil
}
