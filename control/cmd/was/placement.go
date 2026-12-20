package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"was/control/internal/local"
)

// Stable placement for replicas with identical function sets.
func route(nodes, override, function string) (string, error) {
	if override != "" {
		nodes = override
	}
	hosts := strings.Split(nodes, ",")
	for i, addr := range hosts {
		h, err := local.Resolve(addr)
		if err != nil {
			return "", err
		}
		hosts[i] = h
		if !local.Valid(h) && !local.Remote(h) {
			return "", fmt.Errorf("expected shm://NAME or remote IP:port, got %q", h)
		}
	}
	slices.Sort(hosts)
	h := fnv.New32a()
	h.Write([]byte(function))
	return hosts[int(h.Sum32()%uint32(len(hosts)))], nil
}

type admissionRejectedError struct {
	status string
	body   string
}

func (e *admissionRejectedError) Error() string { return fmt.Sprintf("%s: %s", e.status, e.body) }

// A marked missing function can race withdrawal. Keep it separate from
// overload so benchmarks still count an absent deployment as a failure.
type missingFunctionError struct{ status string }

func (e *missingFunctionError) Error() string { return e.status + ": unknown function" }

func retryable(err error) bool {
	var missing *missingFunctionError
	if errors.As(err, &missing) {
		return true
	}
	var rej *admissionRejectedError
	if errors.As(err, &rej) {
		return true
	}
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

func parseSchedulers(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool, len(parts))
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if !local.Valid(p) && !local.Remote(p) {
			return nil, fmt.Errorf("expected shm://NAME or remote IP:port for -scheduler, got %q", p)
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("empty -scheduler list")
	}
	return out, nil
}

// A placement belongs to one serial caller. Fixed-rate calls share only
// the immutable direct host. No request waits on a placement cache lock.
type placement struct {
	host       string
	client     *http.Client
	schedulers []string
	preferred  int
	function   string
	expires    time.Time
}

func (p *placement) renew(exclude string) error {
	var lastErr error
	for offset := range len(p.schedulers) {
		idx := (p.preferred + offset) % len(p.schedulers)
		start := time.Now()
		host, ttl, err := place(p.client, p.schedulers[idx], p.function, exclude)
		if err != nil {
			lastErr = err
			continue
		}
		// Conservatively charge the entire placement round trip to the lease.
		expiry := start.Add(ttl)
		if !time.Now().Before(expiry) || host == exclude {
			lastErr = errors.New("expired or excluded placement")
			continue
		}
		p.host, p.preferred, p.expires = host, idx, expiry
		return nil
	}
	return lastErr
}

// Renew once on proven non-delivery. Never retry a lost or malformed reply.
func (p *placement) invoke(call func(string) error) error {
	if len(p.schedulers) == 0 {
		return call(p.host)
	}
	if !time.Now().Before(p.expires) {
		if err := p.renew(""); err != nil {
			return err
		}
	}
	err := call(p.host)
	if err != nil && retryable(err) {
		p.expires = time.Time{}
		if p.renew(p.host) == nil {
			return call(p.host)
		}
	}
	return err
}

func place(client *http.Client, sched, function, exclude string) (string, time.Duration, error) {
	u := local.Base(sched) + "/place/" + function
	if exclude != "" {
		u += "?exclude=" + url.QueryEscape(exclude)
	}
	resp, err := client.Get(u)
	if err != nil {
		return "", 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil {
		return "", 0, err
	}
	if len(data) > 4096 {
		return "", 0, errors.New("oversized placement response")
	}
	if resp.StatusCode != 200 {
		return "", 0, fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
	}
	var lease struct {
		Address string `json:"address"`
		LeaseMS int64  `json:"lease_ms"`
	}
	const maxLeaseMS = (1<<63 - 1) / int64(time.Millisecond)
	if err := json.Unmarshal(data, &lease); err != nil || lease.LeaseMS <= 0 || lease.LeaseMS > maxLeaseMS {
		return "", 0, errors.New("invalid placement lease")
	}
	if !local.Remote(lease.Address) && !(local.Valid(sched) && local.Valid(lease.Address)) {
		return "", 0, errors.New("unreachable placement endpoint")
	}
	if strings.HasPrefix(u, "https://") && !strings.HasPrefix(local.Base(lease.Address), "https://") {
		return "", 0, errors.New("refusing plaintext placement from HTTPS scheduler")
	}
	return lease.Address, time.Duration(lease.LeaseMS) * time.Millisecond, nil
}

func changeMembership(client *http.Client, sched, operation, address string, out io.Writer) error {
	path := "/nodes/drain"
	body := map[string]any{"address": address}
	if operation == "remove-worker" {
		path = "/nodes/remove"
	} else {
		body["drain"] = operation == "drain"
	}
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	resp, err := client.Post(local.Base(sched)+path, "application/json", bytes.NewReader(encoded))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", resp.Status, bytes.TrimSpace(data))
	}
	if len(data) > 4096 || !json.Valid(data) {
		return errors.New("invalid scheduler response, inspect nodes before retrying")
	}
	_, err = fmt.Fprintln(out, string(bytes.TrimSpace(data)))
	return err
}
