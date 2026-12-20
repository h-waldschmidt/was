package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type memBroker struct {
	ch      chan Message
	mu      sync.Mutex
	acked   []string
	nacked  []string
	requeue []string
	dlq     map[string]string
	dlqErr  error
}

func newMemBroker(msgs ...Message) *memBroker {
	ch := make(chan Message, len(msgs))
	for _, m := range msgs {
		ch <- m
	}
	close(ch)
	return &memBroker{ch: ch, dlq: make(map[string]string)}
}

type disconnectedBroker struct {
	*memBroker
	err error
}

func (b disconnectedBroker) Receive(context.Context) (Message, error) {
	return Message{}, b.err
}

func TestBrokerDisconnectFailsDispatcher(t *testing.T) {
	for _, failure := range []error{io.EOF, fmt.Errorf("fetch offsets: %w", io.EOF)} {
		b := disconnectedBroker{newMemBroker(), failure}
		d, err := NewDispatcher(b, Config{Target: "shm://worker", Function: "f"})
		if err != nil {
			t.Fatal(err)
		}
		if err = d.Run(context.Background()); !errors.Is(err, failure) {
			t.Fatalf("broker returned %v, dispatcher returned %v", failure, err)
		}
		if d.Stats.Processed.Load() != 0 || len(b.acked) != 0 || len(b.nacked) != 0 {
			t.Fatal("dispatched or settled a message after disconnect")
		}
	}
}

func (b *memBroker) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case m, ok := <-b.ch:
		if !ok {
			return Message{}, ErrEndOfStream
		}
		return m, nil
	}
}

func (b *memBroker) Ack(_ context.Context, m Message) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.acked = append(b.acked, m.ID)
	return nil
}

func (b *memBroker) Nack(_ context.Context, m Message, requeue bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if requeue {
		b.requeue = append(b.requeue, m.ID)
	} else {
		b.nacked = append(b.nacked, m.ID)
	}
	return nil
}

func (b *memBroker) PublishDLQ(_ context.Context, m Message, reason string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dlqErr != nil {
		return b.dlqErr
	}
	b.dlq[m.ID] = reason
	return nil
}

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDispatcherAckRetryAndDLQSemantics(t *testing.T) {
	broker := newMemBroker(
		Message{ID: "ok-1", Topic: "events", Payload: []byte("hello")},
		Message{ID: "retry-ok", Topic: "events", Payload: []byte("retry")},
		Message{ID: "trap-422", Topic: "events", Payload: []byte("bad")},
		Message{ID: "ambiguous-502", Topic: "events", Payload: []byte("lost")},
		Message{ID: "exhausted-dial", Topic: "events", Payload: []byte("down")},
	)

	var retryCalls, trapCalls, lostCalls, dialCalls atomic.Int32
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		s := string(body)
		switch {
		case strings.Contains(s, `"hello"`):
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
		case strings.Contains(s, `"retry"`):
			if retryCalls.Add(1) == 1 {
				return &http.Response{
					StatusCode: 503,
					Header:     http.Header{"Was-Admission": []string{"rejected"}},
					Body:       io.NopCloser(strings.NewReader("busy")),
				}, nil
			}
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
		case strings.Contains(s, `"bad"`):
			trapCalls.Add(1)
			return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
		case strings.Contains(s, `"lost"`):
			lostCalls.Add(1)
			return nil, io.ErrUnexpectedEOF
		case strings.Contains(s, `"down"`):
			dialCalls.Add(1)
			return nil, &net.OpError{Op: "dial", Err: errors.New("refused")}
		default:
			return &http.Response{StatusCode: 500, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("unexpected"))}, nil
		}
	})}

	d, err := NewDispatcher(broker, Config{
		Target:      "shm://a",
		Function:    "upper",
		ABI:         "bytes",
		Concurrency: 2,
		MaxRetries:  2,
		BaseBackoff: time.Millisecond,
		Client:      client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	if d.Stats.Processed.Load() != 5 || d.Stats.Acked.Load() != 2 || d.Stats.DLQed.Load() != 3 {
		t.Fatalf("unexpected stats: processed=%d acked=%d dlqed=%d",
			d.Stats.Processed.Load(), d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	if trapCalls.Load() != 1 {
		t.Fatalf("trap 422 was retried (%d calls)", trapCalls.Load())
	}
	if lostCalls.Load() != 1 {
		t.Fatalf("ambiguous lost reply was retried (%d calls)", lostCalls.Load())
	}
	if dialCalls.Load() != 3 {
		t.Fatalf("expected 1 initial + 2 retries for dial error, got %d", dialCalls.Load())
	}
	if _, ok := broker.dlq["trap-422"]; !ok {
		t.Fatal("trap-422 missing from DLQ")
	}
	if _, ok := broker.dlq["ambiguous-502"]; !ok {
		t.Fatal("ambiguous-502 missing from DLQ")
	}
	if _, ok := broker.dlq["exhausted-dial"]; !ok {
		t.Fatal("exhausted-dial missing from DLQ")
	}
}

func TestDispatcherContextCancelAndDLQFailureRequeue(t *testing.T) {
	// 1) Context cancellation during retry backoff must Nack(requeue=true), not DLQ.
	broker := newMemBroker(Message{ID: "cancel-me", Topic: "events", Payload: []byte("wait")})
	ctx, cancel := context.WithCancel(context.Background())
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		go func() {
			time.Sleep(15 * time.Millisecond)
			cancel()
		}()
		return &http.Response{
			StatusCode: 503,
			Header:     http.Header{"Was-Admission": []string{"rejected"}},
			Body:       io.NopCloser(strings.NewReader("busy")),
		}, nil
	})}
	d, err := NewDispatcher(broker, Config{
		Target:      "shm://a",
		Function:    "upper",
		MaxRetries:  3,
		BaseBackoff: 5 * time.Second,
		Client:      client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if len(broker.requeue) != 1 || broker.requeue[0] != "cancel-me" || d.Stats.DLQed.Load() != 0 {
		t.Fatalf("expected requeue on cancel, got requeue=%v dlqed=%d", broker.requeue, d.Stats.DLQed.Load())
	}

	// 2) PublishDLQ failure must Nack(requeue=true) rather than silently Acking/dropping.
	broker2 := newMemBroker(Message{ID: "dlq-fail", Topic: "events", Payload: []byte("bad")})
	broker2.dlqErr = errors.New("dlq unavailable")
	client2 := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
	})}
	d2, err := NewDispatcher(broker2, Config{
		Target:   "shm://a",
		Function: "upper",
		Client:   client2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d2.Run(context.Background()); !errors.Is(err, broker2.dlqErr) {
		t.Fatal(err)
	}
	if len(broker2.requeue) != 1 || broker2.requeue[0] != "dlq-fail" || len(broker2.acked) != 0 || d2.Stats.DLQed.Load() != 0 {
		t.Fatalf("expected requeue on DLQ publish failure, got requeue=%v acked=%v dlqed=%d", broker2.requeue, broker2.acked, d2.Stats.DLQed.Load())
	}
}

type failedSettlement struct {
	*memBroker
	failure error
}

func (b failedSettlement) Ack(ctx context.Context, m Message) error {
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("missing ack deadline")
	}
	return b.failure
}
func (b failedSettlement) Nack(ctx context.Context, m Message, requeue bool) error {
	return b.Ack(ctx, m)
}

func TestStopBeforeAdvancingPastFailedSettlement(t *testing.T) {
	for _, code := range []int{200, 422} {
		broker := failedSettlement{newMemBroker(Message{ID: "0"}, Message{ID: "1"}), errors.New("commit failed")}
		client := &http.Client{Transport: rtFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
		})}
		d, err := NewDispatcher(broker, Config{Target: "shm://a", Function: "upper", Client: client})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Run(context.Background()); !errors.Is(err, broker.failure) {
			t.Fatalf("status %d: %v", code, err)
		}
		if d.Stats.Processed.Load() != 1 || d.Stats.Acked.Load()+d.Stats.DLQed.Load() != 0 {
			t.Fatal("advanced past failed settlement")
		}
	}
}

func TestOrderedBrokersRejectParallelDispatch(t *testing.T) {
	for _, broker := range []Broker{&KafkaBroker{}, &AMQPBroker{}} {
		if _, err := NewDispatcher(broker, Config{Target: "shm://a", Function: "upper", Concurrency: 2}); err == nil {
			t.Fatalf("accepted concurrent dispatch for %T", broker)
		}
	}
}

func TestPartialFrameTimeoutIsNotIdle(t *testing.T) {
	for _, n := range []int{0, 1, 7} {
		a, b := net.Pipe()
		go func() { _, _ = a.Write(make([]byte, n)) }()
		_ = b.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, err := io.ReadFull(&frameReader{r: b}, make([]byte, 8))
		a.Close()
		b.Close()
		if errors.Is(err, errFrameIdle) != (n == 0) || err == nil {
			t.Fatalf("received %d bytes: %v", n, err)
		}
	}
}

func TestInvalidUTF8NeverReachesGuest(t *testing.T) {
	b := newMemBroker(Message{ID: "binary", Payload: []byte{0xff}})
	client := &http.Client{Transport: rtFunc(func(*http.Request) (*http.Response, error) {
		t.Error("dispatched a silently mutated payload")
		return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
	})}
	d, err := NewDispatcher(b, Config{Target: "shm://a", Function: "upper", Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if err = d.Run(context.Background()); err != nil || b.dlq["binary"] == "" {
		t.Fatalf("expected DLQ: %v", err)
	}
}

func TestOnlyBoundedSuccessfulInvocationRepliesAreAcked(t *testing.T) {
	valid := `{"status":"ok"}`
	limit := valid + strings.Repeat(" ", 524288-len(valid))
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"valid", valid, true}, {"atLimit", limit, true}, {"oversize", limit + " ", false},
		{"missing", "{}", false}, {"invalid", "not json", false}, {"trap", `{"status":"trap"}`, false},
		{"trailing", valid + "{}", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newMemBroker(Message{ID: "x"})
			client := &http.Client{Transport: rtFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}
			d, err := NewDispatcher(b, Config{Target: "shm://a", Function: "upper", Client: client, MaxRetries: 2})
			if err != nil {
				t.Fatal(err)
			}
			if err = d.Run(context.Background()); err != nil {
				t.Fatal(err)
			}
			if (len(b.acked) == 1) != tc.ok || (len(b.dlq) == 1) == tc.ok || d.Stats.Retried.Load() != 0 {
				t.Fatalf("acked=%v dlq=%v", b.acked, b.dlq)
			}
		})
	}
}

func TestDispatcherLostReplyNoReplay(t *testing.T) {
	// Real TCP server that reads the request and drops the connection without replying.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var attempts atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			attempts.Add(1)
			buf := make([]byte, 4096)
			_, _ = c.Read(buf)
			_ = c.Close()
		}
	}()

	b := newMemBroker(Message{ID: "m-eof", Payload: []byte("hello")})
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, ln.Addr().String())
		},
	}
	defer tr.CloseIdleConnections()
	d, err := NewDispatcher(b, Config{
		Target:      "192.0.2.1:8080",
		Function:    "upper",
		ABI:         "bytes",
		MaxRetries:  3,
		BaseBackoff: 5 * time.Millisecond,
		Client:      &http.Client{Transport: tr, Timeout: 2 * time.Second},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 1 || d.Stats.Retried.Load() != 0 || d.Stats.DLQed.Load() != 1 || b.dlq["m-eof"] == "" {
		t.Fatalf("lost TCP reply must not replay: attempts=%d retried=%d dlqed=%d dlq=%q",
			attempts.Load(), d.Stats.Retried.Load(), d.Stats.DLQed.Load(), b.dlq["m-eof"])
	}
}

func TestOversizedEventRejectedBeforeDispatch(t *testing.T) {
	for abi, limit := range map[string]int{"bytes": 64 << 10, "i32": 512 << 10} {
		d := Dispatcher{cfg: Config{ABI: abi}}
		if _, err := d.encode(&Message{Payload: make([]byte, limit+1)}); err == nil {
			t.Errorf("%s accepted oversized event", abi)
		}
	}
}
