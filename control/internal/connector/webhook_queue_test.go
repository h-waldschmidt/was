package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func webhookFixture(t *testing.T) (WebhookOptions, Config) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return WebhookOptions{Directory: dir, Topic: "orders", Capacity: 2,
			PublisherToken: "publisher", AdminToken: "operator"},
		Config{Target: "shm://test", Function: "upper", EventSource: "shop", Client: &http.Client{}}
}

func openQueue(t *testing.T, opts WebhookOptions, cfg Config) (*WebhookQueue, *Dispatcher) {
	t.Helper()
	q, d, err := OpenWebhookQueue(opts, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	return q, d
}

func webhookRequest(h http.Handler, method, path, token, id, body string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if id != "" {
		r.Header.Set("X-Message-ID", id)
	}
	r.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func receiveWebhook(t *testing.T, q *WebhookQueue) Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	msg, err := q.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestWebhookAdmissionAndRoles(t *testing.T) {
	opts, cfg := webhookFixture(t)
	q, _ := openQueue(t, opts, cfg)
	h := q.Handler()
	for _, tc := range []struct {
		method, path, token, id, body string
		code                          int
	}{
		{"GET", "/health", "", "", "", 200},
		{"POST", "/publish", "", "key", "test", 401},
		{"POST", "/publish", "operator", "key", "test", 401},
		{"GET", "/queue", "publisher", "", "", 401},
		{"GET", "/dlq", "publisher", "", "", 401},
		{"GET", "/events/1", "publisher", "", "", 401},
		{"POST", "/dlq/1/1/redrive", "publisher", "", "", 401},
		{"POST", "/dlq/1/1/discard", "publisher", "", "", 401},
		{"POST", "/publish", "publisher", "bad id", "x", 400},
		{"POST", "/publish/a%2Fb", "publisher", "k", "x", 400},
		{"POST", "/publish", "publisher", "k", strings.Repeat("x", 65537), 413},
		{"POST", "/publish", "publisher", "k", "first", 202},
		{"POST", "/publish/orders", "publisher", "k", "first", 200},
		{"POST", "/publish", "publisher", "k", "different", 409},
		{"POST", "/publish/other", "publisher", "k", "", 202},
		{"POST", "/publish", "publisher", "other", "full", 503},
		{"GET", "/events/1", "operator", "", "", 200},
		{"GET", "/events/99", "operator", "", "", 404},
		{"GET", "/dlq?after=-1", "operator", "", "", 400},
	} {
		w := webhookRequest(h, tc.method, tc.path, tc.token, tc.id, tc.body)
		if w.Code != tc.code || (w.Header().Get("Was-Admission") == "rejected") != (tc.code == 503) {
			t.Fatalf("%s %s expected %d, got %d %s", tc.method, tc.path, tc.code, w.Code, w.Body)
		}
	}
	msg := receiveWebhook(t, q)
	if msg.Traceparent == "" || string(msg.Payload) != "first" {
		t.Fatal(msg)
	}
	if w := webhookRequest(h, "POST", "/publish", "publisher", "new", "test"); w.Code != 503 {
		t.Fatal("claim freed capacity early")
	}
	if err := q.Ack(t.Context(), msg); err != nil {
		t.Fatal(err)
	}
	if w := webhookRequest(h, "POST", "/publish", "publisher", "", "test"); w.Code != 202 || !strings.Contains(w.Body.String(), `"receipt":"3"`) {
		t.Fatal(w.Body)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, _ := openQueue(t, opts, cfg)
	w := webhookRequest(reopened.Handler(), "POST", "/publish", "publisher", "k", "first")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"status":"acked"`) {
		t.Fatal(w.Code, w.Body)
	}
}

func TestWebhookRecoveryAndGuardedRedrive(t *testing.T) {
	opts, cfg := webhookFixture(t)
	q, d := openQueue(t, opts, cfg)
	for _, id := range []string{"first", "second"} {
		if w := webhookRequest(q.Handler(), "POST", "/publish", "publisher", id, id); w.Code != 202 {
			t.Fatal(w.Body)
		}
	}
	old := receiveWebhook(t, q)
	first, err := d.encode(&old)
	if err != nil || old.EventID == "" {
		t.Fatal(old, err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, d = openQueue(t, opts, cfg)
	h := q.Handler()
	ctx := t.Context()
	msg := receiveWebhook(t, q)
	if msg.producerID != "second" {
		t.Fatal("ambiguous request replayed", msg)
	}
	if err := q.Nack(ctx, msg, true); err != nil {
		t.Fatal(err)
	}
	next := receiveWebhook(t, q)
	if next.attempt != 2 || next.ID != msg.ID {
		t.Fatal(next)
	}
	if err := q.PublishDLQ(ctx, next, strings.Repeat("x", 5000)); err != nil {
		t.Fatal(err)
	}
	w := webhookRequest(h, "GET", "/dlq", "operator", "", "")
	var page []deadWebhook
	if json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page) != 2 ||
		page[0].EventID != old.EventID || !strings.Contains(page[0].Reason, "unknown") ||
		!bytes.Equal(page[0].Payload, old.Payload) || len(page[1].Reason) != 1024 {
		t.Fatal(w.Body)
	}
	if w := webhookRequest(h, "POST", "/publish", "publisher", "more", "x"); w.Code != 503 {
		t.Fatal("dead letters lost capacity")
	}
	if w := webhookRequest(h, "POST", "/dlq/1/1/redrive", "operator", "", ""); w.Code != 204 {
		t.Fatal(w.Code, w.Body)
	}
	retry := receiveWebhook(t, q)
	second, err := d.encode(&retry)
	if err != nil || !bytes.Equal(first, second) || retry.Traceparent != old.Traceparent {
		t.Fatal(err, retry)
	}
	if !errors.Is(q.Ack(ctx, old), errStaleDelivery) {
		t.Fatal("accepted ack from earlier attempt")
	}
	if err := q.PublishDLQ(ctx, retry, "failed again"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path string
		code int
	}{
		{"/dlq/1/1/redrive", 409}, {"/dlq/1/1/discard", 409},
		{"/dlq/1/2/discard", 204}, {"/dlq/1/2/redrive", 409},
	} {
		if w := webhookRequest(h, "POST", tc.path, "operator", "", ""); w.Code != tc.code {
			t.Fatal(tc, w.Code, w.Body)
		}
	}
	if w := webhookRequest(h, "POST", "/publish", "publisher", "first", "first"); w.Code != 200 || !strings.Contains(w.Body.String(), "discarded") {
		t.Fatal(w.Code, w.Body)
	}
}

func TestWebhookExclusiveAndRouteBound(t *testing.T) {
	opts, cfg := webhookFixture(t)
	reject := func(o WebhookOptions, c Config) {
		t.Helper()
		if q, _, err := OpenWebhookQueue(o, c); err == nil {
			q.Close()
			t.Fatal("expected open failure")
		}
	}
	bad := opts
	bad.AdminToken = bad.PublisherToken
	reject(bad, cfg)
	bad.AdminToken = ""
	reject(bad, cfg)
	if err := os.Chmod(opts.Directory, 0755); err != nil {
		t.Fatal(err)
	}
	reject(opts, cfg)
	if err := os.Chmod(opts.Directory, 0700); err != nil {
		t.Fatal(err)
	}
	q, _ := openQueue(t, opts, cfg)
	reject(opts, cfg)
	for _, id := range []string{"x", "y"} {
		if _, _, err := q.publish(t.Context(), Message{ID: id, Topic: "orders", Payload: []byte(id)}); err != nil {
			t.Fatal(err)
		}
	}
	q.Close()
	bad = opts
	bad.Capacity = 1
	reject(bad, cfg)
	bad = opts
	bad.Topic = "new"
	reject(bad, cfg)
	for _, edit := range []func(*Config){
		func(c *Config) { c.EventSource = "other" },
		func(c *Config) { c.Target = "shm://different" },
		func(c *Config) { c.Function = "other" },
		func(c *Config) { c.ABI = "i32"; c.EventSource = "" },
	} {
		changed := cfg
		edit(&changed)
		reject(opts, changed)
	}
	if err := os.Chmod(filepath.Join(opts.Directory, "webhooks.sqlite3"), 0644); err != nil {
		t.Fatal(err)
	}
	reject(opts, cfg)
}

func TestWebhookConcurrentProducersAndConsumers(t *testing.T) {
	opts, cfg := webhookFixture(t)
	opts.Capacity = 40
	cfg.Concurrency = 4
	var seen sync.Map
	var duplicate atomic.Bool
	cfg.Client.Transport = rtFunc(func(r *http.Request) (*http.Response, error) {
		var input struct{ Payload string }
		var e eventEnvelope
		if json.NewDecoder(r.Body).Decode(&input) != nil || json.Unmarshal([]byte(input.Payload), &e) != nil || e.EventID == "" {
			t.Error("missing event")
		}
		if _, loaded := seen.LoadOrStore(e.EventID, true); loaded {
			duplicate.Store(true)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	q, d := openQueue(t, opts, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	h := q.Handler()
	var created atomic.Int64
	var producers sync.WaitGroup
	for range 4 {
		producers.Go(func() {
			for i := range 40 {
				id := fmt.Sprint(i)
				w := webhookRequest(h, "POST", "/publish", "publisher", id, id)
				switch w.Code {
				case 202:
					created.Add(1)
				case 200:
				default:
					t.Errorf("publish %d %s", w.Code, w.Body)
				}
			}
		})
	}
	producers.Wait()
	for d.Stats.Acked.Load() < 40 && ctx.Err() == nil {
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil || duplicate.Load() || d.Stats.Acked.Load() != 40 || created.Load() != 40 {
		t.Fatalf("created=%d acked=%d duplicate=%v err=%v", created.Load(), d.Stats.Acked.Load(), duplicate.Load(), err)
	}
}

func TestWebhookFailedWritesAndUncertainDelivery(t *testing.T) {
	opts, cfg := webhookFixture(t)
	cfg.Client.Transport = rtFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF })
	q, d := openQueue(t, opts, cfg)
	if _, err := q.db.Exec(`CREATE TRIGGER broken BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'disk error'); END;`); err != nil {
		t.Fatal(err)
	}
	w := webhookRequest(q.Handler(), "POST", "/publish", "publisher", "a", "a")
	if w.Code != 503 || w.Header().Get("Was-Admission") != "" || strings.Contains(w.Body.String(), "disk error") {
		t.Fatal(w.Code, w.Body)
	}
	if _, err := q.db.Exec(`DROP TRIGGER broken; CREATE TRIGGER no_dlq BEFORE UPDATE OF state ON events WHEN NEW.state='dead'
 BEGIN SELECT RAISE(ABORT,'disk error'); END;`); err != nil {
		t.Fatal(err)
	}
	w = webhookRequest(q.Handler(), "POST", "/publish", "publisher", "a", "a")
	if w.Code != 202 {
		t.Fatal(w.Code, w.Body)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := d.Run(ctx); err == nil || !strings.Contains(err.Error(), "disk error") {
		t.Fatal("failed settlement must stop delivery", err)
	}
	if _, err := q.db.Exec("DROP TRIGGER no_dlq"); err != nil {
		t.Fatal(err)
	}
	q.Close()
	resumed, _ := openQueue(t, opts, cfg)
	w = webhookRequest(resumed.Handler(), "GET", "/dlq", "operator", "", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "unknown") {
		t.Fatal("ambiguous delivery requeued", w.Body)
	}
}

func TestWebhookReceiptRetention(t *testing.T) {
	opts, cfg := webhookFixture(t)
	q, _ := openQueue(t, opts, cfg)
	ctx := t.Context()
	for _, id := range []string{"a", "b"} {
		if _, _, err := q.publish(ctx, Message{ID: id, Topic: "orders", Payload: []byte(id)}); err != nil {
			t.Fatal(err)
		}
	}
	a, b := receiveWebhook(t, q), receiveWebhook(t, q)
	if err := q.Ack(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.Exec("UPDATE queue SET completed=4096"); err != nil {
		t.Fatal(err)
	}
	if err := q.Ack(ctx, a); err != nil {
		t.Fatal(err)
	}
	h := q.Handler()
	if w := webhookRequest(h, "GET", "/events/2", "operator", "", ""); w.Code != 404 {
		t.Fatal(w.Body)
	}
	if w := webhookRequest(h, "GET", "/events/1", "operator", "", ""); w.Code != 200 {
		t.Fatal(w.Body)
	}
	if w := webhookRequest(h, "POST", "/publish", "publisher", "b", "b"); w.Code != 202 {
		t.Fatal(w.Body)
	}
}
