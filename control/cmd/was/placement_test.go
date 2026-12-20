package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestPlacementChargesRoundTripAndExclusion(t *testing.T) {
	first := time.Now()
	p := placement{function: "demo", schedulers: []string{"shm://slow", "shm://stale", "shm://current"}}
	p.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		host, ttl := "fresh", "5000"
		switch r.Host {
		case "slow":
			ttl = "1"
			time.Sleep(3 * time.Millisecond)
		case "stale":
			host = "old"
		case "current":
			first = time.Now()
		}
		body := `{"address":"shm://` + host + `","lease_ms":` + ttl + `}`
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	if err := p.renew("shm://old"); err != nil || p.preferred != 2 || p.host != "shm://fresh" || p.expires.After(first.Add(5*time.Second)) {
		t.Fatal("used expired or excluded placement", p, err)
	}
}

func TestRawPlacementRetriesOnlyProvenRefusal(t *testing.T) {
	input := []byte{0, '\n', 255}
	for _, tc := range []struct {
		code   int
		marker bool
		retry  bool
	}{{404, true, true}, {503, true, true}, {404, false, false}, {503, false, false},
		{422, true, false}, {502, false, false}, {504, false, false}, {504, true, false}} {
		calls := 0
		p := placement{function: "demo", schedulers: []string{"shm://router"}, host: "shm://stale", expires: time.Now().Add(time.Hour)}
		p.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Host == "router" {
				if r.URL.Query().Get("exclude") != "shm://stale" {
					t.Fatal("missing exclusion")
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"address":"shm://fresh","lease_ms":5000}`))}, nil
			}
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil || !bytes.Equal(body, input) {
				t.Fatalf("payload changed: %v", body)
			}
			calls++
			if r.Host == "stale" {
				resp := &http.Response{StatusCode: tc.code, Status: http.StatusText(tc.code), Header: http.Header{}, Body: http.NoBody}
				if tc.marker {
					resp.Header.Set("Was-Admission", "rejected")
				}
				return resp, nil
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/octet-stream"}}, Body: io.NopCloser(bytes.NewReader(input))}, nil
		})}
		var out bytes.Buffer
		err := rawCall(p.client, &p, "demo", bytes.NewReader(input), &out)
		if (tc.code == 504) != errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("misclassified timeout for %+v: %v", tc, err)
		}
		if tc.retry {
			if err != nil || calls != 2 || !bytes.Equal(out.Bytes(), input) {
				t.Fatalf("lost retry for %+v: %d %v", tc, calls, err)
			}
		} else if err == nil || calls != 1 || out.Len() != 0 {
			t.Fatalf("replayed %+v: %d %v", tc, calls, err)
		}
	}
}

func TestPlacementDoesNotRetryAmbiguousFailure(t *testing.T) {
	p := placement{host: "shm://old", schedulers: []string{"shm://router"}, expires: time.Now().Add(time.Hour)}
	if err := p.invoke(func(string) error { return io.ErrUnexpectedEOF }); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}
