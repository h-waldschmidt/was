// Package identity obtains workload identities from a local SPIFFE agent.
package identity

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/spiffetls/tlsconfig"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"github.com/spiffe/go-spiffe/v2/workloadapi"
)

// Open pins the workload even when an agent returns multiple SVIDs or
// changes the default identity during rotation.
func Open(ctx context.Context, id spiffeid.ID) (*workloadapi.X509Source, error) {
	addr, _ := workloadapi.GetDefaultAddress()
	if id.IsZero() || !strings.HasPrefix(addr, "unix:///") {
		return nil, errors.New("SPIFFE requires a workload ID and an absolute Unix SPIFFE_ENDPOINT_SOCKET")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	source, err := workloadapi.NewX509Source(ctx, workloadapi.WithClientOptions(workloadapi.WithAddr(addr)),
		workloadapi.WithDefaultX509SVIDPicker(func(all []*x509svid.SVID) *x509svid.SVID {
			for _, s := range all {
				if s.ID == id {
					return s
				}
			}
			return nil
		}))
	if err != nil {
		return nil, fmt.Errorf("open SPIFFE Workload API: %w", err)
	}
	svid, err := source.GetX509SVID()
	if err == nil {
		_, _, err = x509svid.Verify(svid.Certificates, source)
	}
	if err != nil {
		source.Close()
		return nil, fmt.Errorf("no valid SVID for %s: %w", id, err)
	}
	return source, nil
}

func Client(ctx context.Context, localID, serverID string) (*tls.Config, *workloadapi.X509Source, error) {
	for _, name := range []string{"WAS_AUTH_TOKEN", "WAS_ADMIN_TOKEN", "WAS_TLS_CA", "WAS_TLS_CERT", "WAS_TLS_KEY"} {
		if os.Getenv(name) != "" {
			return nil, nil, fmt.Errorf("SPIFFE cannot be combined with %s", name)
		}
	}
	client, err := spiffeid.FromString(localID)
	if err != nil {
		return nil, nil, fmt.Errorf("WAS_SPIFFE_ID: %w", err)
	}
	server, err := spiffeid.FromString(serverID)
	if err != nil {
		return nil, nil, fmt.Errorf("WAS_SPIFFE_SERVER_ID: %w", err)
	}
	source, err := Open(ctx, client)
	if err != nil {
		return nil, nil, err
	}
	cfg := tlsconfig.MTLSClientConfig(source, source, tlsconfig.AuthorizeID(server))
	cfg.MinVersion = tls.VersionTLS13
	return cfg, source, nil
}
