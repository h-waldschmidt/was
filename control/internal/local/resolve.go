package local

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"
)

// Resolve pins a configured service name once, before the usual address
// checks. Dynamic registrations and redirects never trigger DNS lookups.
// TLS endpoints keep the existing IP SAN requirement.
func Resolve(endpoint string) (string, error) {
	if Valid(endpoint) || strings.HasPrefix(endpoint, "https://") {
		return endpoint, nil
	}
	if _, err := netip.ParseAddrPort(endpoint); err == nil {
		return endpoint, nil
	}
	host, port, err := net.SplitHostPort(endpoint)
	if err != nil || host == "" || strings.ContainsAny(host, "/%@") {
		return "", fmt.Errorf("invalid endpoint %q", endpoint)
	}
	if _, err := netip.ParseAddrPort("192.0.2.1:" + port); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return "", err
	}
	if len(ips) != 1 {
		return "", fmt.Errorf("%s must resolve to one address", host)
	}
	return net.JoinHostPort(ips[0].Unmap().String(), port), nil
}
