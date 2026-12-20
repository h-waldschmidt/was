package identity

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// Run from tests/spire.py. The independent probe binary is attested by
// executable path and uses the same client and peer checks as the CLI.
func TestLiveRotation(t *testing.T) {
	addr := os.Getenv("WAS_TEST_SPIRE")
	if addr == "" {
		t.Skip("requires disposable SPIRE authority")
	}
	dir := os.Getenv("WAS_TEST_PHASES")
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	cfg, source, err := Client(ctx, "spiffe://example.org/a/caller", "spiffe://example.org/a/proxy")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	tr := &http.Transport{TLSClientConfig: cfg}
	client := &http.Client{Transport: tr, Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer tr.CloseIdleConnections()
	signal := func(phase string) {
		if err := os.WriteFile(filepath.Join(dir, phase), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	var first, server string
	var warm, cold, handshakes []int64
	rotated, expired, denied := false, false, false
	for i := 0; ctx.Err() == nil; i++ {
		time.Sleep(50 * time.Millisecond)
		fresh := i%10 == 0 || expired
		if fresh {
			tr.CloseIdleConnections()
		}
		fn := "inc"
		if !denied && first != "" {
			fn = "blocked"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+addr+"/invoke/"+fn, strings.NewReader(`{"input":41}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		var reused bool
		var handshakeStart time.Time
		var handshake time.Duration
		trace := &httptrace.ClientTrace{
			GotConn:           func(info httptrace.GotConnInfo) { reused = info.Reused },
			TLSHandshakeStart: func() { handshakeStart = time.Now() },
			TLSHandshakeDone: func(_ tls.ConnectionState, err error) {
				if err == nil {
					handshake = time.Since(handshakeStart)
				}
			},
		}
		start := time.Now()
		resp, err := client.Do(req.WithContext(httptrace.WithClientTrace(ctx, trace)))
		if err != nil {
			if i%50 == 0 {
				t.Logf("request %d failed: %v", i, err)
			}
			if rotated && !expired && strings.Contains(err.Error(), "expired") {
				expired = true
				signal("expired")
			}
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 65536))
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start).Microseconds()
		if fn == "blocked" {
			if resp.StatusCode != 403 {
				t.Fatalf("unauthorized invocation returned %d", resp.StatusCode)
			}
			denied = true
			continue
		}
		if resp.StatusCode != 200 {
			if i%50 == 0 {
				t.Logf("request %d returned %d: %.100s", i, resp.StatusCode, body)
			}
			if resp.StatusCode == 403 && rotated && !expired {
				svid, e := source.GetX509SVID()
				if e == nil && time.Now().After(svid.Certificates[0].NotAfter) {
					expired = true
					signal("expired")
				}
			}
			continue
		}
		var reply struct{ Output int }
		if json.Unmarshal(body, &reply) != nil || reply.Output != 42 {
			t.Fatal("incorrect guest result")
		}
		svid, err := source.GetX509SVID()
		if err != nil {
			t.Fatal(err)
		}
		id, peer := svid.Certificates[0].SerialNumber.String(), resp.TLS.PeerCertificates[0].SerialNumber.String()
		if first == "" {
			first, server = id, peer
		}
		if !reused {
			cold = append(cold, elapsed)
			handshakes = append(handshakes, handshake.Microseconds())
		} else {
			warm = append(warm, elapsed)
		}
		if !rotated && denied && id != first && peer != server && !reused {
			rotated = true
			signal("rotated")
		}
		if expired && id != first && peer != server {
			if len(warm) == 0 || len(cold) == 0 {
				t.Fatal("missing samples")
			}
			slices.Sort(warm)
			slices.Sort(cold)
			slices.Sort(handshakes)
			fmt.Printf("SPIRE verified %d replies, median handshake %d us, new connection %d us, reused %d us\n",
				len(warm)+len(cold), handshakes[len(handshakes)/2], cold[len(cold)/2], warm[len(warm)/2])
			return
		}
	}
	t.Fatalf("rotation=%t expiry=%t denial=%t successes=%d", rotated, expired, denied, len(warm)+len(cold))
}
