package connector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
)

func TestEventIdentity(t *testing.T) {
	msg := Message{Topic: "t", ID: "1", producerID: "abc"}
	for _, tc := range []struct {
		origin eventOrigin
		want   string
	}{
		{&RedisBroker{}, "v1:demo:redis:dA:1"},
		{&KafkaBroker{partition: 3}, "v1:demo:kafka:dA:3:1"},
		{&KafkaBroker{partition: 4}, "v1:demo:kafka:dA:4:1"},
		{&AMQPBroker{vhost: "/"}, "v1:demo:amqp:Lw:dA:YWJj"},
	} {
		if got := tc.origin.eventID("demo", msg); got != tc.want {
			t.Fatalf("got %q, want %q", got, tc.want)
		}
		other := msg
		other.Topic += ":test"
		if tc.origin.eventID("second", msg) == tc.want || tc.origin.eventID("demo", other) == tc.want {
			t.Fatal("event identity shared across sources or topics")
		}
	}
	for _, cfg := range []Config{
		{EventSource: "a:b"}, {EventSource: "demo", ABI: "i32"},
	} {
		cfg.Target, cfg.Function = "shm://worker", "f"
		if _, err := NewDispatcher(&RedisBroker{}, cfg); err == nil {
			t.Fatal("invalid event configuration accepted")
		}
	}
	if _, err := NewDispatcher(newMemBroker(), Config{Target: "shm://worker", Function: "f", EventSource: "demo"}); err == nil {
		t.Fatal("accepted a volatile source")
	}
}

type eventBroker struct {
	*memBroker
	eventOrigin
	dead  Message
	crash bool
}

func (b *eventBroker) PublishDLQ(_ context.Context, msg Message, _ string) error {
	b.dead = msg
	return nil
}

func (b *eventBroker) Ack(ctx context.Context, msg Message) error {
	if b.crash {
		os.Exit(86)
	}
	return b.memBroker.Ack(ctx, msg)
}

func newEventDispatcher(t *testing.T, b Broker, transport rtFunc) *Dispatcher {
	t.Helper()
	d, err := NewDispatcher(b, Config{Target: "shm://worker", Function: "f", EventSource: "demo",
		MaxRetries: 2, BaseBackoff: time.Microsecond, Client: &http.Client{Transport: transport}})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func readEnvelope(t *testing.T, r *http.Request) eventEnvelope {
	t.Helper()
	defer r.Body.Close()
	var input struct{ Payload string }
	var event eventEnvelope
	if json.NewDecoder(r.Body).Decode(&input) != nil || json.Unmarshal([]byte(input.Payload), &event) != nil || event.EventID == "" {
		t.Error("missing guest event envelope")
	}
	return event
}

func TestEventIDOnRetryAndDeadLetter(t *testing.T) {
	msg := Message{ID: "1-0", Topic: "t", Payload: []byte("hello")}
	b := &eventBroker{memBroker: newMemBroker(msg), eventOrigin: &RedisBroker{}}
	calls := 0
	d := newEventDispatcher(t, b, func(r *http.Request) (*http.Response, error) {
		event := readEnvelope(t, r)
		if event.EventID != "v1:demo:redis:dA:1-0" || event.Payload != "hello" {
			t.Error("wrong event", event)
		}
		calls++
		if calls <= 2 {
			return &http.Response{StatusCode: []int{404, 503}[calls-1], Header: http.Header{"Was-Admission": {"rejected"}},
				Body: io.NopCloser(strings.NewReader("busy"))}, nil
		}
		return nil, io.ErrUnexpectedEOF
	})
	if err := d.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || b.dead.EventID != "v1:demo:redis:dA:1-0" || string(b.dead.Payload) != "hello" || len(b.nacked) != 1 {
		t.Fatalf("wrong retry or dead letter %d %#v", calls, b.dead)
	}
}

func TestEventRejectionBeforeDispatch(t *testing.T) {
	for _, msg := range []Message{
		{ID: "1:2", Topic: "q", Payload: []byte("no message_id")},
		{ID: "1:3", Topic: "q", producerID: "p", Payload: []byte(strings.Repeat("x", 64<<10))},
	} {
		b := &eventBroker{memBroker: newMemBroker(msg), eventOrigin: &AMQPBroker{vhost: "/"}}
		d := newEventDispatcher(t, b, func(r *http.Request) (*http.Response, error) {
			t.Error("invalid event reached guest")
			return nil, io.ErrUnexpectedEOF
		})
		if err := d.Run(context.Background()); err != nil || b.dead.ID != msg.ID || len(b.nacked) != 1 {
			t.Fatalf("missing rejection %+v, %v", b.dead, err)
		}
	}
}

func TestCrashAfterEffectBeforeAck(t *testing.T) {
	// The separate process commits an effect, sees success and dies at
	// settlement. A new AMQP session gets a different delivery handle.
	const child = "WAS_TEST_EFFECT_DB"
	path := os.Getenv(child)
	crash := path != ""
	if !crash {
		path = filepath.Join(t.TempDir(), "effects.db")
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashAfterEffectBeforeAck$")
		cmd.Env = append(os.Environ(), child+"="+path)
		output, err := cmd.CombinedOutput()
		var status *exec.ExitError
		if !errors.As(err, &status) || status.ExitCode() != 86 {
			t.Fatalf("expected pre-ack crash, got %v %s", err, output)
		}
	}
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("CREATE TABLE IF NOT EXISTS effects (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	msg := Message{ID: "2:4", producerID: "invoice-1", Topic: "charges", Payload: []byte("100")}
	if crash {
		msg.ID = "1:27"
	}
	b := &eventBroker{memBroker: newMemBroker(msg), eventOrigin: &AMQPBroker{vhost: "/"}, crash: crash}
	d := newEventDispatcher(t, b, func(r *http.Request) (*http.Response, error) {
		event := readEnvelope(t, r)
		// The row is the effect. The uniqueness constraint and the effect
		// commit together. No connector-side marker can substitute for this.
		res, err := db.Exec("INSERT INTO effects VALUES(?,?) ON CONFLICT(event_id) DO NOTHING", event.EventID, event.Payload)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil || (n == 1) != crash {
			return nil, errors.New("effect applied an unexpected number of times")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	if err := d.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM effects WHERE payload='100'").Scan(&count); err != nil ||
		count != 1 || len(b.acked) != 1 || b.acked[0] != "2:4" {
		t.Fatalf("effects %d, acknowledgements %v, error %v", count, b.acked, err)
	}
}

func TestEventShutdownDrainsDispatchedCall(t *testing.T) {
	msg := Message{ID: "1-0", Topic: "t", Payload: []byte("hello")}
	b := &eventBroker{memBroker: newMemBroker(msg, msg), eventOrigin: &RedisBroker{}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := newEventDispatcher(t, b, func(r *http.Request) (*http.Response, error) {
		_ = readEnvelope(t, r)
		cancel()
		if _, ok := r.Context().Deadline(); !ok || r.Context().Err() != nil {
			t.Error("shutdown must permit a bounded wait for an in-flight reply")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(b.acked) != 1 || len(b.ch) != 1 || len(b.requeue) != 0 || b.dead.ID != "" {
		t.Fatal("shutdown lost or duplicated a delivery")
	}
}
