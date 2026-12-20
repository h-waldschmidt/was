package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
)

type WebhookOptions struct {
	Directory, Topic           string
	Capacity                   int
	PublisherToken, AdminToken string
}

// WebhookQueue is a single-process SQLite inbox. Only the dispatcher and
// HTTP handlers access this database. No lock spans a guest invocation.
type WebhookQueue struct {
	opts       WebhookOptions
	source     string
	db         *sql.DB
	lock       *os.File
	ready      chan struct{}
	publishers chan struct{}
}

// OpenWebhookQueue validates the dispatcher before creating persistent state.
// Bind the queue to this exact route so a configuration mistake on restart
// cannot silently send old events to a different function.
func OpenWebhookQueue(opts WebhookOptions, cfg Config) (*WebhookQueue, *Dispatcher, error) {
	if opts.Capacity < 1 || opts.Capacity > 65536 || !validTopic(opts.Topic) {
		return nil, nil, errors.New("expected webhook capacity 1..65536 and a valid default topic")
	}
	if opts.PublisherToken != "" || opts.AdminToken != "" {
		if opts.PublisherToken == "" || opts.AdminToken == "" || opts.PublisherToken == opts.AdminToken {
			return nil, nil, errors.New("durable webhook requires distinct WAS_BROKER_AUTH_TOKEN and WAS_BROKER_ADMIN_TOKEN when authenticated")
		}
	}
	q := &WebhookQueue{opts: opts, source: cfg.EventSource, ready: make(chan struct{}, 1), publishers: make(chan struct{}, 32)}
	d, err := NewDispatcher(q, cfg)
	if err != nil {
		return nil, nil, err
	}
	if err := q.open(d.cfg); err != nil {
		q.Close()
		return nil, nil, fmt.Errorf("open webhook queue: %w", err)
	}
	q.notify()
	return q, d, nil
}

func (q *WebhookQueue) notify() {
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

var (
	errQueueFull     = errors.New("webhook queue full")
	errIDConflict    = errors.New("message ID already used for a different payload")
	errStaleDelivery = errors.New("event state or delivery attempt has changed")
)

type receipt struct {
	Seq     int64  `json:"receipt,string"`
	ID      string `json:"id"`
	Topic   string `json:"topic"`
	Status  string `json:"status"`
	Attempt int64  `json:"attempt"`
}

func (q *WebhookQueue) publish(ctx context.Context, msg Message) (receipt, bool, error) {
	key := sha256.Sum256(msg.Payload)
	row := receipt{ID: msg.ID, Topic: msg.Topic, Status: "queued"}
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return row, false, err
	}
	defer tx.Rollback()
	var stored []byte
	err = tx.QueryRowContext(ctx, `SELECT seq,state,attempt,digest FROM events WHERE topic=? AND id=?`,
		msg.Topic, msg.ID).Scan(&row.Seq, &row.Status, &row.Attempt, &stored)
	if err == nil {
		if !bytes.Equal(stored, key[:]) {
			return row, false, errIDConflict
		}
		return row, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return row, false, err
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO events(topic,id,digest,payload,trace,state)
 SELECT ?,?,?,?,?,'queued' FROM queue WHERE active < ? RETURNING seq`,
		msg.Topic, msg.ID, key[:], msg.Payload, msg.Traceparent, q.opts.Capacity).Scan(&row.Seq)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, errQueueFull
	}
	if err != nil {
		return row, false, err
	}
	if err := tx.Commit(); err != nil {
		return row, false, err
	}
	q.notify()
	return row, true, nil
}

// Coalesce wakeups and pass the signal along after each claim. The database
// owns the backlog. No polling, second in-memory queue or idle writer needed.
func (q *WebhookQueue) Receive(ctx context.Context) (Message, error) {
	for {
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case <-q.ready:
		}
		msg, err := q.claim(ctx)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		q.notify()
		return msg, err
	}
}

func (q *WebhookQueue) claim(ctx context.Context) (Message, error) {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return Message{}, err
	}
	defer tx.Rollback()
	var msg Message
	err = tx.QueryRowContext(ctx, `UPDATE events SET state='in_flight', attempt=attempt+1
 WHERE seq=(SELECT seq FROM events WHERE state='queued' ORDER BY seq LIMIT 1)
 RETURNING seq,id,topic,payload,trace,attempt`).Scan(&msg.ID, &msg.producerID, &msg.Topic, &msg.Payload, &msg.Traceparent, &msg.attempt)
	if err != nil {
		return Message{}, err
	}
	if err := tx.Commit(); err != nil {
		return Message{}, err
	}
	return msg, nil
}

func (q *WebhookQueue) transition(ctx context.Context, id string, attempt int64, from, to, reason string) error {
	var result sql.Result
	var err error
	if to == "acked" || to == "discarded" {
		result, err = q.db.ExecContext(ctx, `UPDATE events SET state=?,payload=NULL,trace='',reason='',
 finished=(SELECT completed+1 FROM queue) WHERE seq=? AND attempt=? AND state=?`, to, id, attempt, from)
	} else {
		result, err = q.db.ExecContext(ctx, `UPDATE events SET state=?,reason=? WHERE seq=? AND attempt=? AND state=?`,
			to, reason, id, attempt, from)
	}
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errStaleDelivery
	}
	if to == "queued" {
		q.notify()
	}
	return nil
}

func (q *WebhookQueue) Ack(ctx context.Context, msg Message) error {
	return q.transition(ctx, msg.ID, msg.attempt, "in_flight", "acked", "")
}

func (q *WebhookQueue) Nack(ctx context.Context, msg Message, requeue bool) error {
	if !requeue {
		return errors.New("retiring a webhook requires an atomic dead-letter move")
	}
	return q.transition(ctx, msg.ID, msg.attempt, "in_flight", "queued", "")
}

func (q *WebhookQueue) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	// Bound worker-supplied error text separately from the original event.
	return q.transition(ctx, msg.ID, msg.attempt, "in_flight", "dead", reason[:min(len(reason), 1024)])
}
