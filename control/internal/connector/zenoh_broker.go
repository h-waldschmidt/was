package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tmaxmax/go-sse"
)

// ZenohBroker connects to a Zenoh router's built-in REST/SSE bridge (zenoh-plugin-rest,
// default port 8000) to subscribe to a key expression via Server-Sent Events
// (GET /<keyexpr> with Accept: text/event-stream) and publish dead letters via
// PUT /<keyexpr>/dlq.
type ZenohBroker struct {
	baseURL string
	keyExpr string
	dlqExpr string
	client  *http.Client

	rxMu   sync.Mutex
	conMu  sync.Mutex
	closed bool
	resp   *http.Response
	next   func() (sse.Event, error, bool)
	stop   func()
	seq    atomic.Uint64
}

// NewZenohBroker creates a Zenoh REST/SSE adapter for baseURL (e.g. "http://192.168.1.10:8000" or "host:8000").
func NewZenohBroker(baseURL, keyExpr string, client *http.Client) (*ZenohBroker, error) {
	baseURL = strings.TrimSpace(baseURL)
	if baseURL == "" {
		return nil, errors.New("zenoh REST address is required")
	}
	if !strings.HasPrefix(baseURL, "http://") && !strings.HasPrefix(baseURL, "https://") {
		baseURL = "http://" + baseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	keyExpr = strings.Trim(keyExpr, "/")
	if keyExpr == "" {
		keyExpr = "was/events"
	}
	if client == nil {
		client = &http.Client{
			Transport: &http.Transport{
				DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
				ResponseHeaderTimeout: 5 * time.Second,
				IdleConnTimeout:       30 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	return &ZenohBroker{
		baseURL: baseURL,
		keyExpr: keyExpr,
		dlqExpr: keyExpr + "/dlq",
		client:  client,
	}, nil
}

// Close closes any active SSE stream immediately without waiting on Receive.
func (b *ZenohBroker) Close() {
	b.conMu.Lock()
	b.closed = true
	if b.resp != nil {
		_ = b.resp.Body.Close()
		b.resp = nil
	}
	b.conMu.Unlock()
	b.rxMu.Lock()
	if b.stop != nil {
		b.stop()
	}
	b.rxMu.Unlock()
}

func (b *ZenohBroker) Receive(ctx context.Context) (Message, error) {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()

	for {
		if ctx.Err() != nil {
			return Message{}, ctx.Err()
		}
		b.conMu.Lock()
		if b.closed {
			b.conMu.Unlock()
			return Message{}, ErrEndOfStream
		}
		b.conMu.Unlock()

		if b.next == nil {
			req, err := http.NewRequestWithContext(ctx, "GET", b.baseURL+"/"+b.keyExpr, nil)
			if err != nil {
				return Message{}, err
			}
			req.Header.Set("Accept", "text/event-stream")
			resp, err := b.client.Do(req)
			if err != nil {
				if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
					return Message{}, err
				}
				continue
			}
			if resp.StatusCode != http.StatusOK {
				_ = resp.Body.Close()
				if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
					return Message{}, err
				}
				continue
			}
			b.conMu.Lock()
			if b.closed {
				b.conMu.Unlock()
				_ = resp.Body.Close()
				return Message{}, ErrEndOfStream
			}
			b.resp = resp
			b.conMu.Unlock()
			b.next, b.stop = iter.Pull2(sse.Read(resp.Body, &sse.ReadConfig{MaxEventSize: 128 << 10}))
		}
		ev, err, ok := b.next()
		if !ok || err != nil {
			b.stop()
			b.next = nil
			b.conMu.Lock()
			if b.resp != nil {
				_ = b.resp.Body.Close()
				b.resp = nil
			}
			b.conMu.Unlock()
			if ctx.Err() != nil {
				return Message{}, ctx.Err()
			}
			if err != nil {
				return Message{}, fmt.Errorf("read zenoh event: %w", err)
			}
			if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
				return Message{}, err
			}
			continue
		}
		if strings.EqualFold(ev.Type, "DELETE") {
			continue
		}
		data := ev.Data
		// Zenoh REST SSE payloads are JSON objects {"key":"...","value":...} or raw strings.
		var sample struct {
			Key         string          `json:"key"`
			Value       json.RawMessage `json:"value"`
			Traceparent string          `json:"traceparent"`
		}
		payload := []byte(data)
		topic := b.keyExpr
		var tp string
		if json.Unmarshal([]byte(data), &sample) == nil && len(sample.Value) > 0 && !bytes.Equal(sample.Value, []byte("null")) {
			if sample.Key != "" {
				topic = sample.Key
			}
			tp = sample.Traceparent
			var s string
			if json.Unmarshal(sample.Value, &s) == nil {
				payload = []byte(s)
			} else {
				payload = sample.Value
			}
		}
		return Message{
			ID:          fmt.Sprintf("zenoh-%d", b.seq.Add(1)),
			Topic:       topic,
			Payload:     payload,
			Traceparent: tp,
		}, nil
	}
}

func (b *ZenohBroker) Ack(context.Context, Message) error        { return nil }
func (b *ZenohBroker) Nack(context.Context, Message, bool) error { return nil }

func (b *ZenohBroker) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	env, err := json.Marshal(DLQEntry{
		ID:      msg.ID,
		Topic:   msg.Topic,
		Reason:  reason,
		Payload: string(msg.Payload),
	})
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, "PUT", b.baseURL+"/"+b.dlqExpr, bytes.NewReader(env))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 300 {
		return fmt.Errorf("zenoh DLQ PUT failed: %s", resp.Status)
	}
	return nil
}
