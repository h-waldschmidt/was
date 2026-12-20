package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"was/control/internal/artifact"
)

func TestBuildInventoryIsAtomicAndBounded(t *testing.T) {
	s := scheduler{listen: "shm://router"}
	b := artifact.Build{SHA256: strings.Repeat("a", 64), Contract: strings.Repeat("b", 64)}
	inv := inventory{Builds: buildList{}}
	for i := range 32 {
		name := fmt.Sprintf("%064d", i)
		inv.Functions = append(inv.Functions, name)
		inv.Builds[name] = b
	}
	submit := func(inv inventory, want int) {
		t.Helper()
		data, err := json.Marshal(struct {
			inventory
			Address  string `json:"address"`
			Capacity int    `json:"capacity"`
		}{inv, "shm://replica", 1})
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		s.registerNode(w, httptest.NewRequest("POST", "/nodes/register", strings.NewReader(string(data))))
		if w.Code != want {
			t.Fatalf("size %d: %d %s", len(data), w.Code, w.Body)
		}
	}
	submit(inv, 200)
	q := selection{function: inv.Functions[0], pin: artifact.Pin{SHA256: b.SHA256, Contract: b.Contract}}
	for _, bad := range []inventory{
		{Functions: inv.Functions, Builds: buildList{}},
		{Builds: inv.Builds},
		{Functions: functionList{q.function}, Builds: buildList{"other": b}},
		{Functions: functionList{q.function}, Builds: buildList{q.function: {SHA256: b.SHA256}}},
		{Functions: functionList{q.function}, Builds: buildList{q.function: {SHA256: strings.ToUpper(b.SHA256), Contract: b.Contract}}},
	} {
		submit(bad, 400)
	}
	n, _, status := s.choose(q, nil)
	if status != 200 {
		t.Fatal("failed registration replaced a valid inventory")
	}
	s.nodes = append(s.nodes, &node{Address: "shm://legacy", Capacity: 1})
	if _, _, status = s.choose(q, nil); status != 503 {
		t.Fatal("busy build must not fall through", status)
	}
	s.release(n, false)
	// A name-only renewal replaces both fields. Never reuse stale digests.
	submit(inventory{Functions: inv.Functions}, 200)
	if _, _, status = s.choose(q, nil); status != 404 {
		t.Fatal("stale pin after downgrade", status)
	}
	q.pin = artifact.Pin{}
	if _, _, status = s.choose(q, nil); status != 200 {
		t.Fatal("ordinary calls lost eligibility")
	}
}

func TestProxyPreservesBuildDuringFailover(t *testing.T) {
	b := artifact.Build{SHA256: strings.Repeat("9", 64), Contract: strings.Repeat("c", 64)}
	token := b.SHA256 + "." + b.Contract
	s := scheduler{heartbeatTTL: time.Minute}
	for _, addr := range []string{"shm://first", "shm://second"} {
		s.nodes = append(s.nodes, &node{Address: addr, Capacity: 1, Functions: functionList{"inc"}, Builds: buildList{"inc": b}})
	}
	calls := 0
	s.client = &http.Client{Transport: transport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != "/invoke/inc/build/"+token {
			t.Fatalf("selector lost: %s", r.URL.Path)
		}
		calls++
		resp := &http.Response{StatusCode: 200, Body: http.NoBody, Header: http.Header{}}
		if calls == 1 {
			resp.StatusCode = 404
			resp.Header.Set("Was-Admission", "rejected")
		}
		return resp, nil
	})}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /invoke/{name}/build/{build}", s.invoke)
	mux.HandleFunc("GET /place/{name}/build/{build}", s.place)
	for _, test := range []struct {
		method, path string
		code         int
	}{
		{"POST", "/invoke/inc/build/" + token, 200},
		{"POST", "/invoke/inc/build/" + token + ".", 400},
		{"POST", "/invoke/inc/build/" + b.SHA256 + "." + b.SHA256, 404},
		{"GET", "/place/inc/build/" + strings.ToUpper(token), 400},
		{"GET", "/place/inc/build/" + token, 200},
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(test.method, test.path, nil))
		if w.Code != test.code {
			t.Fatalf("%v got %d", test, w.Code)
		}
	}
	if calls != 2 || s.nodes[0].active != 0 || s.nodes[1].active != 0 {
		t.Fatal("reservation leak or unexpected replays", calls)
	}
}

// Keep transport wakeups and guest execution out of the cost of checking and
// forwarding a pin. Use was bench for the complete round trip.
func BenchmarkProxyBuild(b *testing.B) {
	build := artifact.Build{SHA256: strings.Repeat("a", 64), Contract: strings.Repeat("b", 64)}
	s := scheduler{nodes: []*node{{
		Address: "shm://worker", Capacity: 1, Functions: functionList{"inc"}, Builds: buildList{"inc": build},
	}}, client: &http.Client{Transport: transport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /invoke/{name}", s.invoke)
	mux.HandleFunc("POST /invoke/{name}/build/{build}", s.invoke)
	for _, tc := range []struct{ name, suffix string }{
		{"name", ""},
		{"module", "/build/" + build.SHA256},
		{"contract", "/build/" + build.SHA256 + "." + build.Contract},
	} {
		b.Run(tc.name, func(b *testing.B) {
			url := "http://local/invoke/inc" + tc.suffix
			b.ReportAllocs()
			for b.Loop() {
				r, err := http.NewRequest(http.MethodPost, url, strings.NewReader(`{"input":41}`))
				if err != nil {
					b.Fatal(err)
				}
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				if w.Code != http.StatusOK {
					b.Fatal(w.Code)
				}
			}
		})
	}
}
