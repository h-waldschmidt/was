package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func register(t *testing.T, s *scheduler, address, functions string, want int) {
	t.Helper()
	body := fmt.Sprintf(`{"address":%q,"capacity":2,"functions":%s}`, address, functions)
	w := httptest.NewRecorder()
	s.registerNode(w, httptest.NewRequest("POST", "/nodes/register", strings.NewReader(body)))
	if w.Code != want {
		t.Fatalf("register %s: %d %s", body, w.Code, w.Body)
	}
}

func TestPlacementUsesFunctionInventory(t *testing.T) {
	s := scheduler{listen: "shm://router", heartbeatTTL: 1500 * time.Millisecond}
	register(t, &s, "shm://empty", "[]", 200)
	register(t, &s, "shm://other", `["other"]`, 200)
	register(t, &s, "shm://match", `["z","inc"]`, 200)
	for _, bad := range []string{"null", `["inc","inc"]`, `["foo/bar"]`, `[".."]`, `[1]`} {
		register(t, &s, "shm://match", bad, 400)
	}
	var calls []string
	s.client = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		calls = append(calls, r.Host)
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})}
	for _, route := range []string{"invoke", "raw", "place"} {
		r := httptest.NewRequest("POST", "/"+route+"/inc", strings.NewReader("x"))
		r.SetPathValue("name", "inc")
		w := httptest.NewRecorder()
		switch route {
		case "place":
			s.place(w, r)
			var result struct {
				Address string
				LeaseMS int64 `json:"lease_ms"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.Address != "shm://match" || result.LeaseMS <= 0 || result.LeaseMS > 1500 {
				t.Fatalf("invalid placement %s", w.Body)
			}
		case "raw":
			s.raw(w, r)
		default:
			s.invoke(w, r)
		}
		if w.Code != 200 {
			t.Fatalf("%s: %d %s", route, w.Code, w.Body)
		}
	}
	if strings.Join(calls, ",") != "match,match" {
		t.Fatalf("wrong backend %v", calls)
	}
	register(t, &s, "shm://match", "[]", 200)
	r := httptest.NewRequest("POST", "/invoke/inc", http.NoBody)
	r.SetPathValue("name", "inc")
	w := httptest.NewRecorder()
	s.invoke(w, r)
	if w.Code != 404 || len(calls) != 2 {
		t.Fatalf("stale registration after withdrawal: %d %v", w.Code, calls)
	}
}

func TestProxyDoesNotReadmitInvalidResponses(t *testing.T) {
	for _, tc := range []struct {
		status    int
		marker    bool
		wantCalls int
		wantCode  int
	}{{404, true, 2, 200}, {404, false, 1, 404}, {422, true, 1, 422}, {504, true, 1, 504}} {
		calls := 0
		s := scheduler{nodes: []*node{{Address: "shm://old", Capacity: 1}, {Address: "shm://new", Capacity: 1}}}
		s.client = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "bytes" {
				t.Fatal("lost body", err)
			}
			calls++
			resp := &http.Response{StatusCode: 200, Body: http.NoBody, Header: http.Header{}}
			if calls == 1 {
				resp.StatusCode = tc.status
				if tc.marker {
					resp.Header.Set("Was-Admission", "rejected")
				}
			}
			return resp, nil
		})}
		r := httptest.NewRequest("POST", "/raw/demo", strings.NewReader("bytes"))
		r.SetPathValue("name", "demo")
		w := httptest.NewRecorder()
		s.raw(w, r)
		if calls != tc.wantCalls || w.Code != tc.wantCode {
			t.Fatalf("%+v: calls %d, status %d", tc, calls, w.Code)
		}
	}
}

func TestLeaseCannotOutliveHeartbeat(t *testing.T) {
	now := time.Now()
	n := &node{Address: "shm://worker", Capacity: 1, dynamic: true, lastSeen: now}
	s := scheduler{nodes: []*node{n}, heartbeatTTL: 2 * time.Second}
	for _, tc := range []struct {
		age time.Duration
		ttl int64
	}{
		{0, 2000}, {1500 * time.Millisecond, 500}, {2*time.Second - time.Microsecond, 0}, {2 * time.Second, 0},
	} {
		got, ttl, _ := s.chooseAt(selection{lease: true}, now.Add(tc.age), nil)
		if ttl != tc.ttl || (got == nil) != (ttl == 0) {
			t.Fatalf("age %v: got %d", tc.age, ttl)
		}
	}
	if !s.isExpired(n, now.Add(2*time.Second)) {
		t.Fatal("inclusive expiry")
	}
}

func TestStaticInventoryAndBusyMatch(t *testing.T) {
	var c config
	if err := json.Unmarshal([]byte(`{"listen":"shm://router","nodes":[{"address":"shm://a","capacity":1,"functions":[]},{"address":"shm://b","capacity":1,"functions":["inc"]}]}`), &c); err != nil {
		t.Fatal(err)
	}
	if err := c.validate(); err != nil {
		t.Fatal(err)
	}
	s := scheduler{nodes: []*node{&c.Nodes[0], &c.Nodes[1]}}
	q := selection{function: "inc"}
	n, _, status := s.choose(q, nil)
	if status != 200 || n != s.nodes[1] {
		t.Fatalf("picked %v status %d", n, status)
	}
	if _, _, status = s.choose(q, nil); status != 503 {
		t.Fatalf("expected refusal, got %d", status)
	}
	s.release(n, false)
	q.tried = map[*node]int{n: 404}
	if _, _, status = s.choose(q, nil); status != 404 {
		t.Fatal("withdrawn function still routed")
	}
	q.tried[n] = 503
	if _, _, status = s.choose(q, nil); status != 503 {
		t.Fatal("busy function treated as withdrawn")
	}
}

func TestProxyResourceLimits(t *testing.T) {
	if connectionLimit(128) != 64 || connectionLimit(65536) != 512 || connectionLimit(1) != 1 {
		t.Fatal("invalid descriptor budget")
	}
	s := scheduler{invocations: make(chan struct{}, 1)}
	s.invocations <- struct{}{}
	for _, route := range []string{"invoke", "raw"} {
		body := strings.NewReader("unread")
		r := httptest.NewRequest("POST", "/"+route+"/inc", body)
		r.SetPathValue("name", "inc")
		w := httptest.NewRecorder()
		if route == "raw" {
			s.raw(w, r)
		} else {
			s.invoke(w, r)
		}
		if body.Len() != 6 || w.Code != 503 || w.Header().Get("Was-Admission") != "rejected" || w.Header().Get("Connection") != "close" {
			t.Fatalf("%s read or retained a refused upload: %d %v", route, w.Code, w.Header())
		}
	}
	<-s.invocations
	r := httptest.NewRequest("POST", "/raw/inc", strings.NewReader(strings.Repeat("x", 65537)))
	r.SetPathValue("name", "inc")
	r.ContentLength = -1
	w := httptest.NewRecorder()
	s.raw(w, r)
	if len(s.invocations) != 0 || w.Code != 413 {
		t.Fatal("failed to release oversized request", w.Code)
	}
}
