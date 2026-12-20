package main

import (
	"errors"
	"io"
	"net"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPlacement(t *testing.T) {
	a, err := route("shm://b,shm://a", "", "inc")
	if err != nil {
		t.Fatal(err)
	}
	b, err := route("shm://a,shm://b", "", "inc")
	if err != nil || b != a {
		t.Fatalf("reordered replicas: %q, %q, %v", a, b, err)
	}
	c, err := route("shm://a,shm://b", "[2001:db8::1]:8080", "inc")
	if err != nil || c != "[2001:db8::1]:8080" {
		t.Fatalf("override: %q, %v", c, err)
	}
}

func TestRejectInvalidEndpoints(t *testing.T) {
	for _, addr := range []string{"shm://", "shm://a/b", "localhost:8080", "127.0.0.1:8080", "[::1]:8080", "0.0.0.0:80"} {
		if _, err := route("shm://a,"+addr, "", "inc"); err == nil {
			t.Errorf("accepted %q", addr)
		}
	}
}

func TestRejectInvalidInput(t *testing.T) {
	for _, args := range [][]string{
		{"invoke", "inc", "2147483648"},
		{"invoke", "../metrics", "1"},
		{"-node", "node:65536", "health"},
		{"-n", "0", "bench", "inc", "4"},
	} {
		if run(args, io.Discard) == nil {
			t.Errorf("accepted %v", args)
		}
	}
}

func TestDeployConditionsFailBeforeUpload(t *testing.T) {
	for _, args := range [][]string{
		{"-if-revision", "", "deploy", "calc", "unused.wasm"},
		{"-if-revision", "typo", "deploy", "calc", "unused.wasm"},
		{"-create-only", "-require-same-interface", "deploy", "calc", "unused.wasm"},
		{"-require-same-interface", "delete", "calc"},
	} {
		if err := run(args, io.Discard); err == nil || !strings.HasPrefix(err.Error(), "-") {
			t.Errorf("expected flag validation for %v, got %v", args, err)
		}
	}
}

func TestPercentile(t *testing.T) {
	for p, want := range map[int]int64{50: 2, 95: 5, 99: 5, 100: 5} {
		if got := percentile([]int64{1, 2, 3, 5}, p); got != want {
			t.Errorf("p%d = %d, want %d", p, got, want)
		}
	}
}

func TestRetryable(t *testing.T) {
	if !retryable(&admissionRejectedError{status: "503 Service Unavailable"}) {
		t.Error("expected admission rejection to be retryable")
	}
	if !retryable(&net.OpError{Op: "dial", Err: errors.New("refused")}) {
		t.Error("expected dial error to be retryable")
	}
	if retryable(io.ErrUnexpectedEOF) {
		t.Error("lost reply must not be retryable")
	}
	if retryable(errors.New("422 Unprocessable Entity")) {
		t.Error("trap must not be retryable")
	}
}

func TestSchedulerFlagValidation(t *testing.T) {
	for _, args := range [][]string{
		{"-scheduler", "127.0.0.1:8080", "invoke", "inc", "1"},
		{"-scheduler", "shm://sched", "health"},
		{"-scheduler", "shm://sched", "metrics"},
	} {
		if run(args, io.Discard) == nil {
			t.Errorf("accepted invalid scheduler args %v", args)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPlaceClient(t *testing.T) {
	var seenURI string
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		seenURI = r.URL.RequestURI()
		return &http.Response{
			StatusCode: 200,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"address":"shm://b","lease_ms":5000}`)),
		}, nil
	})}
	addr, ttl, err := place(client, "shm://sched", "inc", "shm://a")
	if err != nil || addr != "shm://b" || ttl != 5*time.Second {
		t.Fatalf("unexpected place result: addr=%q ttl=%v err=%v", addr, ttl, err)
	}
	if seenURI != "/place/inc?exclude=shm%3A%2F%2Fa" {
		t.Fatalf("unexpected place URI: %s", seenURI)
	}

	// Rejects loopback address returned by misconfigured scheduler.
	badClient := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: 200,
			Body:       io.NopCloser(strings.NewReader(`{"address":"127.0.0.1:8080","lease_ms":5000}`)),
		}, nil
	})}
	if _, _, err := place(badClient, "shm://sched", "inc", ""); err == nil {
		t.Fatal("accepted loopback address in placement lease")
	}
}

func TestDeploymentTokenScope(t *testing.T) {
	for _, tc := range []struct{ method, url, want string }{
		{"POST", "https://192.0.2.1:8080/functions", "Bearer admin"},
		{"DELETE", "https://192.0.2.1:8080/functions/inc", "Bearer admin"},
		{"GET", "https://192.0.2.1:8080/functions", "Bearer data"},
		{"GET", "https://192.0.2.1:8080/functions/inc/revisions", "Bearer admin"},
		{"POST", "https://192.0.2.1:8080/functions/inc/rollback/revision", "Bearer admin"},
		{"POST", "https://192.0.2.1:8080/invoke/inc", "Bearer data"},
		{"POST", "https://192.0.2.1:8080/nodes/drain", "Bearer admin"},
		{"POST", "https://192.0.2.1:8080/nodes/remove", "Bearer admin"},
		{"GET", "https://192.0.2.1:8080/nodes", "Bearer data"},
		{"POST", "shm://a/functions", ""},
		{"GET", "https://192.0.2.1:8080/health", ""},
	} {

		req, err := http.NewRequest(tc.method, tc.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		tr := authTransport{token: "data", adminToken: "admin", base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if got := r.Header.Get("Authorization"); got != tc.want {
				t.Errorf("%s %s: got %q", tc.method, tc.url, got)
			}
			return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
		})}
		if _, err := tr.RoundTrip(req); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRejectInvalidLeases(t *testing.T) {
	for _, k := range []string{"WAS_TLS_CA", "WAS_TLS_CERT", "WAS_TLS_KEY"} {
		t.Setenv(k, "")
	}
	for _, body := range []string{
		`{"address":"shm://a","lease_ms":5000}`,
		`{"address":"192.0.2.4:443","lease_ms":5000}`,
		`{"address":"https://192.0.2.4:443","lease_ms":9223372036854775807}`,
		`{"address":"https://192.0.2.4:443","lease_ms":5000}` + strings.Repeat(" ", 4096),
	} {
		client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		if _, _, err := place(client, "https://192.0.2.1:443", "inc", ""); err == nil {
			t.Errorf("accepted invalid lease %.72s", body)
		}
	}
}

func TestRejectInvalidJobID(t *testing.T) {
	for _, id := range []string{"1", "../metrics", "648abcfb-0704-44c8-bdd7-78f891e327bf?x"} {
		if err := run([]string{"job", id}, io.Discard); err == nil || !strings.Contains(err.Error(), "invalid job ID") {
			t.Fatalf("%q: %v", id, err)
		}
	}
}

func TestJobRequiresExplicitReplica(t *testing.T) {
	err := run([]string{"-nodes", "shm://a,shm://b", "job", "648abcfb-0704-44c8-bdd7-78f891e327bf"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "requires -node") {
		t.Fatalf("got %v", err)
	}
}

func TestBenchHostAttribution(t *testing.T) {
	counts := map[string]int{"shm://a": 2, "shm://b": 1}
	summary := benchSummary("inc", []int64{30, 10, 20}, counts, true)
	if _, ok := summary["host"]; ok {
		t.Fatal("mixed samples attributed to one worker")
	}
	if !reflect.DeepEqual(summary["samples_by_host"], counts) || summary["samples"] != 3 || summary["via"] != "lease" {
		t.Fatalf("unexpected summary: %v", summary)
	}
	one := benchSummary("inc", []int64{10}, map[string]int{"shm://a": 1}, false)
	if one["host"] != "shm://a" {
		t.Fatalf("missing single host: %v", one)
	}
}

type cliRT func(*http.Request) (*http.Response, error)

func (f cliRT) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPlaceAnyMultiSchedulerFailover(t *testing.T) {
	scheds, err := parseSchedulers("shm://sched1,shm://sched2")
	if err != nil || len(scheds) != 2 {
		t.Fatalf("parseSchedulers failed: %v %v", scheds, err)
	}
	if _, err := parseSchedulers("shm://sched1,127.0.0.1:8080"); err == nil {
		t.Fatal("accepted loopback scheduler in HA list")
	}
	client := &http.Client{Transport: cliRT(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "sched1" {
			return &http.Response{StatusCode: 503, Status: "503 Service Unavailable", Header: http.Header{}, Body: io.NopCloser(strings.NewReader("no capacity"))}, nil
		}
		return &http.Response{
			StatusCode: 200,
			Status:     "200 OK",
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader(`{"address":"shm://b","lease_ms":5000}`)),
		}, nil
	})}
	p := placement{client: client, schedulers: scheds, function: "inc"}
	before := time.Now()
	if err := p.renew(""); err != nil || p.host != "shm://b" || p.preferred != 1 ||
		p.expires.Before(before.Add(5*time.Second)) || p.expires.After(time.Now().Add(5*time.Second)) {
		t.Fatalf("expected failover to second scheduler, got %+v err=%v", p, err)
	}
}

func TestLatencyDistribution(t *testing.T) {
	samples := make([]int64, 1000)
	for i := range samples {
		samples[i] = int64(1000 - i)
	}
	want := map[string]int64{"p50": 500, "p95": 950, "p99": 990, "p99.9": 999, "max": 1000}
	if got := distribution(samples); !reflect.DeepEqual(got, want) {
		t.Errorf("distribution = %v", got)
	}
}

func TestFixedRateAccountsForOverload(t *testing.T) {
	report := fixedRate(loadConfig{samples: 100, rate: 1000000, limit: 1, workerTimings: true}, func(*invocationResult) error {
		time.Sleep(5 * time.Millisecond)
		return &admissionRejectedError{}
	})
	counts := report["outcomes"].(map[string]int)
	if counts["rejected"] == 0 || counts["skipped"] == 0 || counts["rejected"]+counts["skipped"] != 100 {
		t.Fatal(report)
	}
	if _, ok := report["scheduled_to_reply_ns"]; ok {
		t.Fatal("latency reported for unsuccessful calls")
	}
}

func TestFixedRateTiming(t *testing.T) {
	// All calls fit even when the generator wakes late.
	report := fixedRate(loadConfig{samples: 4, rate: 1000000, limit: 4, workerTimings: true}, func(timing *invocationResult) error {
		timing.Elapsed, timing.Execution = 17, 5
		timing.DeadlineMissed = true
		return nil
	})
	if report["deadline_misses"] != 4 {
		t.Fatal(report)
	}
	for key, want := range map[string]int64{"worker_elapsed_ns": 17, "worker_wait_ns": 12, "execution_ns": 5} {
		got := report[key].(map[string]int64)
		if got["p50"] != want || got["max"] != want {
			t.Fatal(report)
		}
	}
	if report["round_trip_ns"].(map[string]int64)["max"] > report["scheduled_to_reply_ns"].(map[string]int64)["max"] {
		t.Fatal(report)
	}
}

func TestFixedRateInvalidTiming(t *testing.T) {
	for _, sample := range []invocationResult{{Elapsed: 1, Execution: 2}, {Execution: -1}} {
		report := fixedRate(loadConfig{samples: 1, rate: 1, limit: 1, workerTimings: true}, func(timing *invocationResult) error {
			*timing = sample
			return nil
		})
		if report["outcomes"].(map[string]int)["failed"] != 1 || report["worker_elapsed_ns"] != nil || report["scheduler_lag_ns"] == nil {
			t.Fatal(report)
		}
	}
}

func TestSPIFFERequiresSingleHTTPSProxy(t *testing.T) {
	t.Setenv("WAS_SPIFFE_ID", "spiffe://example.org/a/caller")
	t.Setenv("WAS_SPIFFE_SERVER_ID", "spiffe://example.org/a/proxy")
	for _, endpoint := range []string{"shm://a", "192.0.2.2:8443", "https://192.0.2.2:8443,shm://a"} {
		err := run([]string{"-node", endpoint, "invoke", "inc", "1"}, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "SPIFFE requires") {
			t.Fatalf("%s: %v", endpoint, err)
		}
	}
}

func TestOperatorTarget(t *testing.T) {
	for _, name := range []string{"WAS_AUTH_TOKEN", "WAS_ADMIN_TOKEN", "WAS_SPIFFE_ID", "WAS_SPIFFE_SERVER_ID"} {
		t.Setenv(name, "")
	}
	t.Setenv("WAS_OPERATOR_TOKEN", "secret")
	for _, args := range [][]string{
		{"-node", "shm://test", "-worker", "a", "delete", "fn"},
		{"-node", "192.0.2.1:443", "-worker", "a", "delete", "fn"},
		{"-node", "https://192.0.2.1:443", "delete", "fn"},
		{"-node", "https://192.0.2.1:443", "-worker", "a", "invoke", "fn", "1"},
		{"-node", "https://192.0.2.1:443", "-worker", "a", "-scheduler", "shm://s", "delete", "fn"},
	} {
		if err := run(append([]string{"-operator"}, args...), io.Discard); err == nil || !strings.Contains(err.Error(), "-operator requires") {
			t.Fatalf("%v: %v", args, err)
		}
	}
	t.Setenv("WAS_ADMIN_TOKEN", "shared")
	err := run([]string{"-operator", "-node", "https://192.0.2.1:443", "-worker", "a", "delete", "fn"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "cannot be combined") {
		t.Fatalf("mixed credentials: %v", err)
	}
}
