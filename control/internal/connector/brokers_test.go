package connector

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
)

func TestHTTPBrokerBackpressureAuthTraceAndDLQ(t *testing.T) {
	b := NewHTTPBroker("orders", 1, "tok-123")
	h := b.Handler()

	// /health exempt from auth.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/health", nil))
	if rec.Code != 200 {
		t.Fatalf("expected /health 200, got %d", rec.Code)
	}

	// Missing auth -> 401.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/publish", strings.NewReader("a")))
	if rec.Code != 401 {
		t.Fatalf("expected 401 without auth, got %d", rec.Code)
	}

	// Valid publish fills queue (capacity 1) -> 202.
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req := httptest.NewRequest("POST", "/publish/orders", strings.NewReader("hello"))
	req.Header.Set("Authorization", "Bearer tok-123")
	req.Header.Set("Traceparent", tp)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 202 {
		t.Fatalf("expected 202, got %d", rec.Code)
	}

	// Queue full -> 503 + Was-Admission: rejected.
	req2 := httptest.NewRequest("POST", "/publish", strings.NewReader("overflow"))
	req2.Header.Set("Authorization", "Bearer tok-123")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != 503 || rec2.Header().Get("Was-Admission") != "rejected" {
		t.Fatalf("expected 503 rejected, got %d %q", rec2.Code, rec2.Header().Get("Was-Admission"))
	}

	// Dispatch consumes message and propagates Traceparent to worker.
	ctx, cancel := context.WithCancel(context.Background())
	var gotTP string
	var doneOnce sync.Once
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		gotTP = r.Header.Get("Traceparent")
		doneOnce.Do(cancel)
		return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
	})}
	d, err := NewDispatcher(b, Config{
		Target:   "shm://a",
		Function: "upper",
		Client:   client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if gotTP != tp {
		t.Fatalf("traceparent not forwarded: got %q want %q", gotTP, tp)
	}

	// GET /dlq exposes the dead-lettered 422 event.
	reqDLQ := httptest.NewRequest("GET", "/dlq", nil)
	reqDLQ.Header.Set("Authorization", "Bearer tok-123")
	recDLQ := httptest.NewRecorder()
	h.ServeHTTP(recDLQ, reqDLQ)
	if recDLQ.Code != 200 {
		t.Fatalf("expected /dlq 200, got %d", recDLQ.Code)
	}
	var dlq []DLQEntry
	if err := json.Unmarshal(recDLQ.Body.Bytes(), &dlq); err != nil || len(dlq) != 1 || dlq[0].Payload != "hello" {
		t.Fatalf("unexpected DLQ response: %v (%s)", err, recDLQ.Body.String())
	}
}

// mockRedis is an in-process RESP2 server supporting AUTH, XGROUP, XAUTOCLAIM,
// XREADGROUP, XACK, and XADD for testing Redis Streams consumer groups.
type streamEntry struct {
	id          string
	payload     string
	traceparent string
}

type mockRedis struct {
	ln       net.Listener
	mu       sync.Mutex
	password string
	pending  []streamEntry // items eligible for XAUTOCLAIM
	entries  []streamEntry // new items for XREADGROUP
	acked    map[string]bool
	dlq      []string
	wg       sync.WaitGroup
}

func startMockRedis(t *testing.T, password string, pending, entries []streamEntry) *mockRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &mockRedis{
		ln:       ln,
		password: password,
		pending:  pending,
		entries:  entries,
		acked:    make(map[string]bool),
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			m.wg.Add(1)
			go func(conn net.Conn) {
				defer m.wg.Done()
				defer conn.Close()
				m.serveConn(conn)
			}(c)
		}
	}()
	return m
}

func (m *mockRedis) close() {
	_ = m.ln.Close()
	m.wg.Wait()
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("bad array header %q", line)
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(hdr[1:]))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:sz]))
	}
	return args, nil
}

func formatEntryRESP(e streamEntry) string {
	var fields []string
	fields = append(fields, "payload", e.payload)
	if e.traceparent != "" {
		fields = append(fields, "traceparent", e.traceparent)
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "*2\r\n$%d\r\n%s\r\n*%d\r\n", len(e.id), e.id, len(fields))
	for _, f := range fields {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(f), f)
	}
	return sb.String()
}

func (m *mockRedis) serveConn(c net.Conn) {
	r := bufio.NewReader(c)
	authed := m.password == ""
	for {
		args, err := readRESPCommand(r)
		if err != nil {
			return
		}
		cmd := strings.ToUpper(args[0])
		if cmd == "AUTH" {
			if len(args) >= 2 && args[1] == m.password {
				authed = true
				_, _ = io.WriteString(c, "+OK\r\n")
			} else {
				_, _ = io.WriteString(c, "-WRONGPASS invalid password\r\n")
			}
			continue
		}
		if !authed {
			_, _ = io.WriteString(c, "-NOAUTH Authentication required\r\n")
			continue
		}
		m.mu.Lock()
		switch cmd {
		case "XGROUP":
			m.mu.Unlock()
			_, _ = io.WriteString(c, "+OK\r\n")
		case "XAUTOCLAIM":
			if len(m.pending) > 0 {
				e := m.pending[0]
				m.pending = m.pending[1:]
				m.mu.Unlock()
				// Reply: ["0-0", [entry]]
				_, _ = fmt.Fprintf(c, "*2\r\n$3\r\n0-0\r\n*1\r\n%s", formatEntryRESP(e))
			} else {
				m.mu.Unlock()
				_, _ = io.WriteString(c, "*2\r\n$3\r\n0-0\r\n*0\r\n")
			}
		case "XREADGROUP":
			if len(m.entries) > 0 {
				e := m.entries[0]
				m.entries = m.entries[1:]
				stream := args[len(args)-2]
				m.mu.Unlock()
				// Reply: [[stream, [entry]]]
				_, _ = fmt.Fprintf(c, "*1\r\n*2\r\n$%d\r\n%s\r\n*1\r\n%s", len(stream), stream, formatEntryRESP(e))
			} else {
				m.mu.Unlock()
				time.Sleep(15 * time.Millisecond)
				_, _ = io.WriteString(c, "*-1\r\n")
			}
		case "XACK":
			id := args[3]
			m.acked[id] = true
			m.mu.Unlock()
			_, _ = io.WriteString(c, ":1\r\n")
		case "XADD":
			m.dlq = append(m.dlq, strings.Join(args[3:], " "))
			m.mu.Unlock()
			_, _ = io.WriteString(c, "$5\r\n999-0\r\n")
		default:
			m.mu.Unlock()
			_, _ = io.WriteString(c, "-ERR unknown command\r\n")
		}
	}
}

func TestRedisBrokerStreamsReclaimAckAndDLQ(t *testing.T) {
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	mr := startMockRedis(
		t,
		"redis-secret",
		[]streamEntry{{id: "100-0", payload: "reclaimed-item", traceparent: tp}},
		[]streamEntry{
			{id: "101-0", payload: "good-item"},
			{id: "102-0", payload: "bad-item"},
		},
	)
	defer mr.close()

	rb, err := NewRedisBrokerWithOptions(mr.ln.Addr().String(), "jobs", "was-g", "c1", "redis-secret", 1000)
	if err != nil {
		t.Fatal(err)
	}
	defer rb.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var seen int
	var gotTP string
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		seen++
		if seen == 1 {
			gotTP = r.Header.Get("Traceparent")
		}
		if seen == 3 {
			go func() {
				time.Sleep(30 * time.Millisecond)
				cancel()
			}()
		}
		if strings.Contains(string(body), "bad-item") {
			return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})}

	d, err := NewDispatcher(rb, Config{
		Target:   "shm://a",
		Function: "upper",
		Client:   client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if d.Stats.Acked.Load() != 2 || d.Stats.DLQed.Load() != 1 {
		t.Fatalf("unexpected redis stats: acked=%d dlqed=%d", d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	if gotTP != tp {
		t.Fatalf("reclaimed traceparent not forwarded: got %q want %q", gotTP, tp)
	}

	mr.mu.Lock()
	defer mr.mu.Unlock()
	for _, id := range []string{"100-0", "101-0", "102-0"} {
		if !mr.acked[id] {
			t.Fatalf("stream entry %s was not XACKed", id)
		}
	}
	if len(mr.dlq) != 1 || !strings.Contains(mr.dlq[0], "bad-item") {
		t.Fatalf("expected bad-item in DLQ stream, got %v", mr.dlq)
	}
}

func TestRedisClaimCursorAndBusyStream(t *testing.T) {
	c, s := net.Pipe()
	defer c.Close()
	defer s.Close()
	b := RedisBroker{pool: &redis.Pool{MaxIdle: 1, Dial: func() (redis.Conn, error) { return redis.NewConn(c, time.Second, time.Second), nil }}, groupReady: true, topic: "jobs", claimCursor: "0-0"}
	defer b.Close()
	go func() {
		r := bufio.NewReader(s)
		for _, step := range []struct{ command, cursor, reply string }{
			{"XAUTOCLAIM", "0-0", "*2\r\n$3\r\n8-0\r\n*0\r\n"},
			{"XAUTOCLAIM", "8-0", "*2\r\n$3\r\n0-0\r\n*0\r\n"},
			{"XREADGROUP", "", "*1\r\n*2\r\n$4\r\njobs\r\n*1\r\n" + formatEntryRESP(streamEntry{id: "12-0", payload: "fresh"})},
			{"XAUTOCLAIM", "0-0", "*2\r\n$3\r\n0-0\r\n*1\r\n" + formatEntryRESP(streamEntry{id: "9-0", payload: "pending"})},
		} {
			args, err := readRESPCommand(r)
			if err != nil || len(args) < 6 || args[0] != step.command || (step.cursor != "" && args[5] != step.cursor) {
				t.Errorf("expected %s %s, got %v (%v)", step.command, step.cursor, args, err)
				s.Close()
				return
			}
			if _, err := io.WriteString(s, step.reply); err != nil {
				return
			}
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for _, id := range []string{"12-0", "9-0"} {
		b.nextClaim = time.Time{} // Simulate the periodic deadline, with no idle polls.
		if msg, err := b.Receive(ctx); err != nil || msg.ID != id {
			t.Fatalf("expected %s got %v (%v)", id, msg, err)
		}
	}
}
