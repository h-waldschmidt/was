// Package connector implements a pluggable event/queue broker dispatcher that
// consumes messages from any Broker adapter (Kafka, RabbitMQ, BlazingMQ, ZeroMQ,
// Zenoh, etc.), dispatches them into was-node over shm:// or remote HTTP (or via
// was-scheduler placement leases), and enforces ack/nack/retry/DLQ semantics.
package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"was/control/internal/local"
)

var validFnName = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)

const maxRetryBackoff = 10 * time.Second

// ErrEndOfStream is returned by Receive only for exhausted input or an
// intentional local close. A transport EOF must reach the supervisor.
var ErrEndOfStream = errors.New("broker input ended")

// Message is a single event received from a queue or pub/sub broker.
type Message struct {
	ID          string // Delivery handle used for settlement. Can change on redelivery.
	EventID     string // Stable across retries and redelivery when EventSource is set.
	producerID  string // Original publisher key for RabbitMQ or a durable webhook.
	attempt     int64  // Guards settlement after a manual webhook redrive.
	kafka       *kafkaDelivery
	Topic       string
	Payload     []byte
	Traceparent string
}

// Broker is the pluggable interface implemented by Kafka, RabbitMQ, BlazingMQ,
// ZeroMQ, Zenoh, or custom adapters.
type Broker interface {
	Receive(ctx context.Context) (Message, error)
	Ack(ctx context.Context, msg Message) error
	Nack(ctx context.Context, msg Message, requeue bool) error
	PublishDLQ(ctx context.Context, msg Message, reason string) error
}

// Config controls how a Dispatcher routes broker messages to a target function.
type Config struct {
	Target      string        // shm://NAME or remote IP:port
	Function    string        // target Wasm function name
	EventSource string        // opt-in stable event identity for byte guests
	ABI         string        // "bytes" (default) or "i32"
	Concurrency int           // parallel consumer workers (default 1)
	MaxRetries  int           // retries on proven non-delivery or admission rejection
	BaseBackoff time.Duration // initial retry backoff (doubles per attempt)
	AuthToken   string        // optional Bearer token for remote worker/scheduler (defaults to WAS_AUTH_TOKEN)
	Client      *http.Client
}

// Stats tracks lock-free connector delivery counters.
type Stats struct {
	Processed atomic.Uint64
	Acked     atomic.Uint64
	Retried   atomic.Uint64
	DLQed     atomic.Uint64
}

type Dispatcher struct {
	broker Broker
	cfg    Config
	Stats  Stats
}

func NewDispatcher(broker Broker, cfg Config) (*Dispatcher, error) {
	if broker == nil {
		return nil, errors.New("broker is required")
	}
	target, err := local.Resolve(cfg.Target)
	if err != nil {
		return nil, err
	}
	cfg.Target = target
	if !local.Valid(cfg.Target) && !local.Remote(cfg.Target) {
		return nil, fmt.Errorf("invalid target %q (expected shm://NAME or remote IP:port)", cfg.Target)
	}
	if !validFnName.MatchString(cfg.Function) || cfg.Function == "." || cfg.Function == ".." {
		return nil, fmt.Errorf("invalid function name %q", cfg.Function)
	}
	if cfg.ABI == "" {
		cfg.ABI = "bytes"
	}
	if cfg.ABI != "bytes" && cfg.ABI != "i32" {
		return nil, fmt.Errorf("unsupported ABI %q (expected bytes or i32)", cfg.ABI)
	}
	if cfg.EventSource != "" {
		if !validFnName.MatchString(cfg.EventSource) || cfg.EventSource == "." || cfg.EventSource == ".." {
			return nil, errors.New("invalid event source name")
		}
		if _, ok := broker.(eventOrigin); !ok || cfg.ABI != "bytes" {
			return nil, errors.New("event-source requires a bytes guest on Redis, Kafka, RabbitMQ or an HTTP queue with -queue-dir")
		}
	}
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 1
	}
	// Kafka commits and AMQP publisher confirms require ordered delivery.
	switch broker.(type) {
	case *KafkaBroker, *AMQPBroker:
		if cfg.Concurrency != 1 {
			return nil, fmt.Errorf("%T requires concurrency=1", broker)
		}
	}
	if b, ok := broker.(*KafkaBroker); ok && b.managed && (cfg.EventSource == "" || cfg.MaxRetries > 3) {
		return nil, errors.New("managed Kafka requires event-source and at most three retries")
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 10 * time.Millisecond
	}
	cfg.BaseBackoff = min(cfg.BaseBackoff, maxRetryBackoff)
	if cfg.AuthToken == "" {
		cfg.AuthToken = os.Getenv("WAS_AUTH_TOKEN")
	}
	if cfg.Client == nil {
		tr, err := local.NewRemoteTransport(max(cfg.Concurrency*2, 16))
		if err != nil {
			return nil, err
		}
		cfg.Client = &http.Client{
			Transport:     local.NewTransport(tr),
			Timeout:       12 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &Dispatcher{broker: broker, cfg: cfg}, nil
}

// Run starts Concurrency worker goroutines consuming from Broker until ctx is cancelled
// or Broker.Receive returns ErrEndOfStream. Other receive errors stop all workers.
func (d *Dispatcher) Run(ctx context.Context) error {
	defer d.cfg.Client.CloseIdleConnections()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	var wg sync.WaitGroup
	errCh := make(chan error, d.cfg.Concurrency)
	for range d.cfg.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for runCtx.Err() == nil {
				msg, err := d.broker.Receive(runCtx)
				if err == nil {
					err = d.handleMessage(runCtx, msg)
				} else if err == ErrEndOfStream || (runCtx.Err() != nil && errors.Is(err, runCtx.Err())) {
					return
				}
				if err != nil {
					errCh <- err
					cancelRun()
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

type outcome int

const (
	outcomeOK outcome = iota
	outcomeRetryable
	outcomePermanent
)

func (d *Dispatcher) encode(msg *Message) ([]byte, error) {
	if d.cfg.EventSource != "" {
		msg.EventID = d.broker.(eventOrigin).eventID(d.cfg.EventSource, *msg)
		if msg.EventID == "" {
			return nil, errors.New("event-source requires a publisher message_id on RabbitMQ")
		}
	}
	if d.cfg.ABI == "i32" {
		if len(msg.Payload) > 512<<10 {
			return nil, errors.New("event exceeds request limit")
		}
		body := bytes.TrimSpace(msg.Payload)
		if !bytes.HasPrefix(body, []byte("{")) {
			body = []byte(fmt.Sprintf(`{"input":%s}`, body))
		}
		return body, nil
	}
	if len(msg.Payload) > 64<<10 {
		return nil, errors.New("event exceeds guest payload limit")
	}
	if !utf8.Valid(msg.Payload) {
		return nil, errors.New("guest payload must be UTF-8")
	}
	payload := string(msg.Payload)
	if d.cfg.EventSource != "" {
		envelope, err := json.Marshal(eventEnvelope{EventID: msg.EventID, Payload: payload})
		if err != nil {
			return nil, err
		}
		if len(envelope) > 64<<10 {
			return nil, errors.New("event envelope exceeds guest payload limit")
		}
		payload = string(envelope)
	}
	return json.Marshal(struct {
		Payload string `json:"payload"`
	}{payload})
}

func (d *Dispatcher) invokeOnce(ctx context.Context, msg Message, body []byte) (outcome, string) {
	// Detach from shutdown cancellation once dispatched so in-flight calls observe
	// their reply rather than dead-lettering healthy executions on SIGTERM.
	reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, "POST", local.Base(d.cfg.Target)+"/invoke/"+d.cfg.Function, bytes.NewReader(body))
	if err != nil {
		return outcomePermanent, err.Error()
	}
	req.Header.Set("Content-Type", "application/json")
	if msg.Traceparent != "" {
		req.Header.Set("Traceparent", msg.Traceparent)
	}
	if d.cfg.AuthToken != "" && !local.Valid(d.cfg.Target) {
		req.Header.Set("Authorization", "Bearer "+d.cfg.AuthToken)
	}
	resp, err := d.cfg.Client.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return outcomeRetryable, "dial error: " + err.Error()
		}
		// Ambiguous transport failure after dispatch: never replay, route to DLQ.
		return outcomePermanent, "ambiguous transport error: " + err.Error()
	}
	defer resp.Body.Close()
	const maxReply = 512 << 10
	data, rerr := local.ReadBody(resp.Body, resp.ContentLength, maxReply+1)
	if rerr != nil {
		return outcomePermanent, "read response error: " + rerr.Error()
	}
	if len(data) > maxReply {
		return outcomePermanent, "invocation reply exceeds 512 KiB"
	}
	if resp.StatusCode == http.StatusOK {
		var reply struct {
			Status string `json:"status"`
		}
		if json.Unmarshal(data, &reply) != nil || reply.Status != "ok" {
			return outcomePermanent, "missing or invalid invocation success response"
		}
		return outcomeOK, ""
	}
	// Only explicit worker admission rejection proves the invocation was never enqueued.
	if local.RejectedBeforeDispatch(resp) {
		return outcomeRetryable, "admission rejected"
	}
	return outcomePermanent, fmt.Sprintf("http %d: %s", resp.StatusCode, bytes.TrimSpace(data))
}

func (d *Dispatcher) handleMessage(ctx context.Context, msg Message) error {
	d.Stats.Processed.Add(1)
	if ctx.Err() != nil {
		return d.requeue(msg)
	}
	// Compute once and reuse the exact same request for every safe retry.
	// Settlement and dead-letter publication retain the original payload.
	body, err := d.encode(&msg)
	if err != nil {
		return d.deadLetter(msg, err.Error())
	}
	backoff := d.cfg.BaseBackoff
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return d.requeue(msg)
		}
		result, reason := d.invokeOnce(ctx, msg, body)
		switch result {
		case outcomeOK:
			ackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := d.broker.Ack(ackCtx, msg); err != nil {
				return fmt.Errorf("ack %q: %w", msg.ID, err)
			}
			d.Stats.Acked.Add(1)
			return nil
		case outcomeRetryable:
			if ctx.Err() != nil {
				return d.requeue(msg)
			}
			if attempt < d.cfg.MaxRetries {
				d.Stats.Retried.Add(1)
				if waitBackoff(ctx, backoff) != nil {
					return d.requeue(msg)
				}
				backoff = min(backoff*2, maxRetryBackoff)
				continue
			}
			reason = "max retries exceeded: " + reason
		}
		return d.deadLetter(msg, reason)
	}
}

// Never retire the original until the DLQ write succeeds.
func (d *Dispatcher) deadLetter(msg Message, reason string) error {
	dlqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	err := d.broker.PublishDLQ(dlqCtx, msg, reason)
	cancel()
	// A durable webhook moves the original row atomically. Never requeue
	// a failed write here. The guest could already have applied the event.
	if _, atomicMove := d.broker.(*WebhookQueue); atomicMove {
		if err != nil {
			return fmt.Errorf("move webhook %q to DLQ: %w", msg.ID, err)
		}
		d.Stats.DLQed.Add(1)
		return nil
	}
	if err != nil {
		return errors.Join(fmt.Errorf("publish DLQ %q: %w", msg.ID, err), d.requeue(msg))
	}
	nackCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.broker.Nack(nackCtx, msg, false); err != nil {
		return fmt.Errorf("retire %q after DLQ: %w", msg.ID, err)
	}
	d.Stats.DLQed.Add(1)
	return nil
}

func (d *Dispatcher) requeue(msg Message) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := d.broker.Nack(ctx, msg, true); err != nil {
		return fmt.Errorf("requeue %q: %w", msg.ID, err)
	}
	return nil
}

// A timeout permits another poll only before the first byte. After that the
// stream is mid-frame and the adapter must reconnect to regain framing.
var errFrameIdle = errors.New("idle connection")

type frameReader struct {
	r       io.Reader
	started bool
}

func (f *frameReader) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if n > 0 {
		f.started = true
	}
	if !f.started && errors.Is(err, os.ErrDeadlineExceeded) {
		return 0, errFrameIdle
	}
	return n, err
}

func waitBackoff(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
