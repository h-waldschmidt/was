package connector

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"was/control/internal/auth"
)

var messageKey = regexp.MustCompile(`^[a-zA-Z0-9._:-]{1,128}$`)

func validTopic(s string) bool {
	return validFnName.MatchString(s) && s != "." && s != ".."
}

// Protect management operations separately from publication. A producer
// must never be able to replay, discard or read other people's payloads.
func (q *WebhookQueue) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") })
	handle := func(pattern, token string, handler http.HandlerFunc) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if token != "" && !auth.Require(w, r, token) {
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
			defer cancel()
			handler(w, r.WithContext(ctx))
		})
	}
	handle("POST /publish", q.opts.PublisherToken, q.handlePublish)
	handle("POST /publish/{topic}", q.opts.PublisherToken, q.handlePublish)
	handle("GET /queue", q.opts.AdminToken, q.handleStats)
	handle("GET /events/{receipt}", q.opts.AdminToken, q.handleReceipt)
	handle("GET /dlq", q.opts.AdminToken, q.handleDLQ)
	handle("POST /dlq/{receipt}/{attempt}/redrive", q.opts.AdminToken, q.resolve("queued"))
	handle("POST /dlq/{receipt}/{attempt}/discard", q.opts.AdminToken, q.resolve("discarded"))
	return mux
}

func writeWebhookJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func webhookFailure(w http.ResponseWriter, err error) {
	// A lost commit response is ambiguous. Never mark it as a refusal.
	log.Printf("webhook storage: %v", err)
	http.Error(w, "queue storage unavailable", http.StatusServiceUnavailable)
}

func (q *WebhookQueue) handlePublish(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if topic == "" {
		topic = q.opts.Topic
	}
	id := r.Header.Get("X-Message-ID")
	if len(r.Header.Values("X-Message-ID")) == 0 {
		id = rand.Text()
	} else if len(r.Header.Values("X-Message-ID")) != 1 || !messageKey.MatchString(id) {
		http.Error(w, "invalid X-Message-ID", 400)
		return
	}
	trace := r.Header.Get("Traceparent")
	if !validTopic(topic) || len(trace) > 128 || len(r.Header.Values("Traceparent")) > 1 {
		http.Error(w, "invalid topic or traceparent", 400)
		return
	}
	select {
	case q.publishers <- struct{}{}:
		defer func() { <-q.publishers }()
	default:
		w.Header().Set("Connection", "close")
		rejectWebhook(w)
		return
	}
	body, ok := readWebhook(w, r)
	if !ok {
		return
	}
	row, created, err := q.publish(r.Context(), Message{ID: id, Topic: topic, Payload: body, Traceparent: trace})
	switch {
	case errors.Is(err, errQueueFull):
		rejectWebhook(w)
	case errors.Is(err, errIDConflict):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		webhookFailure(w, err)
	case created:
		writeWebhookJSON(w, http.StatusAccepted, row)
	default:
		writeWebhookJSON(w, http.StatusOK, row)
	}
}

func (q *WebhookQueue) handleStats(w http.ResponseWriter, r *http.Request) {
	var queued, running, dead, completed int64
	err := q.db.QueryRowContext(r.Context(), `SELECT
 (SELECT count(*) FROM events WHERE state='queued'),
 (SELECT count(*) FROM events WHERE state='in_flight'),
 (SELECT count(*) FROM events WHERE state='dead'), completed FROM queue`).Scan(&queued, &running, &dead, &completed)
	if err != nil {
		webhookFailure(w, err)
		return
	}
	writeWebhookJSON(w, 200, map[string]int64{"queued": queued, "in_flight": running, "dead": dead,
		"completed": completed, "capacity": int64(q.opts.Capacity)})
}

func (q *WebhookQueue) handleReceipt(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.ParseInt(r.PathValue("receipt"), 10, 64)
	if err != nil || n < 1 {
		http.Error(w, "invalid receipt", 400)
		return
	}
	row := receipt{Seq: n}
	err = q.db.QueryRowContext(r.Context(), `SELECT id,topic,state,attempt FROM events WHERE seq=?`, n).
		Scan(&row.ID, &row.Topic, &row.Status, &row.Attempt)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		http.Error(w, "unknown receipt", 404)
	case err != nil:
		webhookFailure(w, err)
	default:
		writeWebhookJSON(w, 200, row)
	}
}

type deadWebhook struct {
	receipt
	EventID string `json:"event_id,omitempty"`
	Payload []byte `json:"payload_base64"`
	Reason  string `json:"reason"`
}

func (q *WebhookQueue) handleDLQ(w http.ResponseWriter, r *http.Request) {
	var after int64
	if value := r.URL.Query().Get("after"); value != "" {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 {
			http.Error(w, "invalid receipt cursor", 400)
			return
		}
		after = n
	}
	rows, err := q.db.QueryContext(r.Context(), `SELECT seq,topic,id,attempt,payload,reason
 FROM events WHERE state='dead' AND seq>? ORDER BY seq LIMIT 16`, after)
	if err != nil {
		webhookFailure(w, err)
		return
	}
	defer rows.Close()
	page := make([]deadWebhook, 0, 16)
	for rows.Next() {
		var e deadWebhook
		if err := rows.Scan(&e.Seq, &e.Topic, &e.ID, &e.Attempt, &e.Payload, &e.Reason); err != nil {
			webhookFailure(w, err)
			return
		}
		e.Status = "dead"
		if q.source != "" {
			e.EventID = q.eventID(q.source, Message{Topic: e.Topic, producerID: e.ID})
		}
		page = append(page, e)
	}
	if err := rows.Err(); err != nil {
		webhookFailure(w, err)
		return
	}
	// Finish the read before writing to a potentially slow HTTP client.
	writeWebhookJSON(w, 200, page)
}

// Guard both ID and attempt. A retried operator request must never act on
// a later failure of the same event, even when redelivery is immediate.
func (q *WebhookQueue) resolve(state string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		seq, err := strconv.ParseInt(r.PathValue("receipt"), 10, 64)
		attempt, err2 := strconv.ParseInt(r.PathValue("attempt"), 10, 64)
		if err != nil || err2 != nil || seq < 1 || attempt < 1 || r.ContentLength != 0 {
			http.Error(w, "expected a receipt, attempt and empty body", 400)
			return
		}
		err = q.transition(r.Context(), strconv.FormatInt(seq, 10), attempt, "dead", state, "")
		switch {
		case errors.Is(err, errStaleDelivery):
			http.Error(w, err.Error(), http.StatusConflict)
		case err != nil:
			webhookFailure(w, err)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}
}
