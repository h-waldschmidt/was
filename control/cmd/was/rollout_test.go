package main

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestRolloutStopsOnLostOrInvalidReceipt(t *testing.T) {
	for _, tc := range []struct {
		code   int
		status string
	}{{0, "unknown"}, {200, "unknown"}, {412, "rejected"}, {500, "unknown"}} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			posts := 0
			report := rolloutReport{Name: "calc", ABI: "i32"}
			w := rolloutWorker{Address: "shm://first", Previous: "41000000-4444-4444-8444-000000000001", Action: "replace"}
			client := &http.Client{Transport: cliRT(func(r *http.Request) (*http.Response, error) {
				if r.Method != "POST" || r.URL.Path != "/functions/calc/replace/"+w.Previous {
					t.Fatal("unexpected request", r.URL)
				}
				posts++
				if tc.code == 0 {
					return nil, io.ErrUnexpectedEOF
				}
				return &http.Response{StatusCode: tc.code, Status: fmt.Sprint(tc.code), Body: io.NopCloser(strings.NewReader("{}"))}, nil
			})}
			if err := w.apply(client, &report, []byte("{}"), nil); err == nil || w.Status != tc.status || posts != 1 || w.Revision != "" {
				t.Fatal(w, posts, err)
			}
		})
	}
}

func TestRolloutRejectsDriftDuringProbe(t *testing.T) {
	const id = "41000000-4444-4444-8444-000000000001"
	report := rolloutReport{Name: "calc", ABI: "i32", SHA256: strings.Repeat("a", 64)}
	w := rolloutWorker{Address: "shm://first", Previous: id, Action: "keep"}
	active := id
	calls := 0
	client := &http.Client{Transport: cliRT(func(r *http.Request) (*http.Response, error) {
		if r.Method != "GET" || r.URL.Path != "/functions/calc/revisions" {
			return nil, errors.New("unexpected request")
		}
		history := fmt.Sprintf(`[{"active":true,"sha256":%q,"revision":%q}]`, report.SHA256, active)
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(history))}, nil
	})}
	probe := func(host string, r *invocationResult) error {
		active = "41000000-4444-4444-8444-000000000002"
		calls++
		return nil
	}
	err := w.apply(client, &report, nil, probe)
	if err == nil || !strings.Contains(err.Error(), "changed") || calls != 1 || w.Status != "unverified" {
		t.Fatal(w, calls, err)
	}
}
