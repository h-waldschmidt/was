package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"was/control/internal/auth"
)

const (
	maxHTTPPayloadBytes = 65536
	maxDLQEntries       = 256
)

// DLQEntry records a dead-lettered event for inspection via GET /dlq.
type DLQEntry struct {
	ID      string `json:"id"`
	Topic   string `json:"topic"`
	Reason  string `json:"reason"`
	Payload string `json:"payload"`
}

// HTTPBroker is a bounded push-queue / webhook Broker adapter.
// Producers POST raw payloads to /publish (or /publish/{topic}); when the queue
// is full, it returns 503 with Was-Admission: rejected for upstream backpressure.
type HTTPBroker struct {
	topic     string
	authToken string
	ch        chan Message
	seq       atomic.Uint64

	dlqMu sync.Mutex
	dlq   []DLQEntry
}

// NewHTTPBroker creates a bounded HTTP push-queue broker.
func NewHTTPBroker(topic string, queueSize int, authToken string) *HTTPBroker {
	if topic == "" {
		topic = "events"
	}
	if queueSize < 1 {
		queueSize = 1024
	}
	return &HTTPBroker{
		topic:     topic,
		authToken: authToken,
		ch:        make(chan Message, queueSize),
	}
}

// Handler returns the HTTP handler exposing POST /publish, POST /publish/{topic},
// GET /dlq, and GET /health.
func (b *HTTPBroker) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, "ok")
	})
	mux.HandleFunc("POST /publish", b.handlePublish)
	mux.HandleFunc("POST /publish/{topic}", b.handlePublish)
	mux.HandleFunc("GET /dlq", b.handleDLQ)
	if b.authToken == "" {
		return mux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/health" {
			mux.ServeHTTP(w, r)
			return
		}
		if !auth.Require(w, r, b.authToken) {
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (b *HTTPBroker) handlePublish(w http.ResponseWriter, r *http.Request) {
	body, ok := readWebhook(w, r)
	if !ok {
		return
	}
	topic := r.PathValue("topic")
	if topic == "" {
		topic = b.topic
	}
	id := r.Header.Get("X-Message-ID")
	if id == "" {
		id = fmt.Sprintf("%s-%d", topic, b.seq.Add(1))
	}
	msg := Message{
		ID:          id,
		Topic:       topic,
		Payload:     body,
		Traceparent: r.Header.Get("Traceparent"),
	}
	select {
	case b.ch <- msg:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"id":     id,
			"topic":  topic,
			"status": "queued",
		})
	default:
		rejectWebhook(w)
	}
}

func readWebhook(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHTTPPayloadBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return nil, false
		}
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return nil, false
	}
	return body, true
}

func rejectWebhook(w http.ResponseWriter) {
	w.Header().Set("Was-Admission", "rejected")
	http.Error(w, "queue full", http.StatusServiceUnavailable)
}

func (b *HTTPBroker) handleDLQ(w http.ResponseWriter, _ *http.Request) {
	b.dlqMu.Lock()
	snapshot := make([]DLQEntry, len(b.dlq))
	copy(snapshot, b.dlq)
	b.dlqMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(snapshot)
}

func (b *HTTPBroker) Receive(ctx context.Context) (Message, error) {
	select {
	case <-ctx.Done():
		return Message{}, ctx.Err()
	case msg := <-b.ch:
		return msg, nil
	}
}

func (b *HTTPBroker) Ack(context.Context, Message) error { return nil }

func (b *HTTPBroker) Nack(_ context.Context, msg Message, requeue bool) error {
	if !requeue {
		return nil
	}
	select {
	case b.ch <- msg:
		return nil
	default:
		return fmt.Errorf("requeue failed: queue full")
	}
}

func (b *HTTPBroker) PublishDLQ(_ context.Context, msg Message, reason string) error {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	if len(b.dlq) >= maxDLQEntries {
		copy(b.dlq, b.dlq[1:])
		b.dlq = b.dlq[:maxDLQEntries-1]
	}
	b.dlq = append(b.dlq, DLQEntry{
		ID:      msg.ID,
		Topic:   msg.Topic,
		Reason:  reason,
		Payload: string(msg.Payload),
	})
	return nil
}
