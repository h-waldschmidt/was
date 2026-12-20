package connector

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gomodule/redigo/redis"
)

// RedisBroker keeps a dedicated blocking reader separate from settlement.
type RedisBroker struct {
	topic, group, consumer string
	claimIdleMS            int64
	pool                   *redis.Pool
	closed                 atomic.Bool
	rxMu                   sync.Mutex
	groupReady             bool
	claimCursor            string
	nextClaim              time.Time
}

// NewRedisBroker creates a Redis Streams consumer-group adapter.
// Password defaults to WAS_REDIS_PASSWORD if set.
func NewRedisBroker(addr, topic string) (*RedisBroker, error) {
	return NewRedisGroupBroker(addr, topic, "was-group")
}

func NewRedisGroupBroker(addr, topic, group string) (*RedisBroker, error) {
	host, _ := os.Hostname()
	if host == "" {
		host = "was"
	}
	consumer := fmt.Sprintf("%s-%d", host, os.Getpid())
	return NewRedisBrokerWithOptions(addr, topic, group, consumer, os.Getenv("WAS_REDIS_PASSWORD"), 30_000)
}

// NewRedisBrokerWithOptions creates a Redis Streams adapter with explicit group, consumer, auth, and reclaim idle time.
func NewRedisBrokerWithOptions(addr, topic, group, consumer, password string, claimIdleMS int64) (*RedisBroker, error) {
	if addr == "" {
		return nil, errors.New("redis address is required")
	}
	if topic == "" {
		topic = "events"
	}
	if group == "" {
		group = "was-group"
	}
	if consumer == "" {
		consumer = "was-consumer"
	}
	if claimIdleMS <= 0 {
		claimIdleMS = 30_000
	}
	address, secure := strings.CutPrefix(addr, "rediss://")
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	if password != "" && !secure && !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("remote Redis credentials require rediss://host:port")
	}
	pool := &redis.Pool{
		MaxIdle: 4, MaxActive: 8, Wait: true, IdleTimeout: time.Minute,
		DialContext: func(ctx context.Context) (redis.Conn, error) {
			return redis.DialContext(ctx, "tcp", address,
				redis.DialUseTLS(secure), redis.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13, ServerName: host}),
				redis.DialPassword(password), redis.DialConnectTimeout(2*time.Second),
				redis.DialReadTimeout(3*time.Second), redis.DialWriteTimeout(3*time.Second))
		},
	}
	return &RedisBroker{topic: topic, group: group, consumer: consumer, claimIdleMS: claimIdleMS, claimCursor: "0-0", pool: pool}, nil
}

func (b *RedisBroker) Close() { b.closed.Store(true); _ = b.pool.Close() }

func streamMessage(raw any, topic string) (Message, error) {
	entry, err := redis.Values(raw, nil)
	if err != nil || len(entry) != 2 {
		return Message{}, errors.New("malformed Redis stream entry")
	}
	id, err := redis.String(entry[0], nil)
	if err != nil || id == "" {
		return Message{}, errors.New("invalid Redis stream ID")
	}
	fields, err := redis.Strings(entry[1], nil)
	if err != nil || len(fields) < 2 || len(fields)%2 != 0 {
		return Message{}, errors.New("invalid Redis stream fields")
	}
	msg := Message{ID: id, Topic: topic, Payload: []byte(fields[1])}
	for i := 0; i < len(fields); i += 2 {
		switch fields[i] {
		case "payload":
			msg.Payload = []byte(fields[i+1])
		case "traceparent":
			msg.Traceparent = fields[i+1]
		}
	}
	return msg, nil
}

func (b *RedisBroker) read(ctx context.Context, c redis.Conn) (Message, error) {
	if !b.groupReady {
		_, err := redis.DoContext(c, ctx, "XGROUP", "CREATE", b.topic, b.group, "0", "MKSTREAM")
		if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP ") {
			return Message{}, err
		}
		b.groupReady = true
	}
	for ctx.Err() == nil {
		if b.closed.Load() {
			return Message{}, ErrEndOfStream
		}
		if !time.Now().Before(b.nextClaim) {
			page, err := redis.Values(redis.DoContext(c, ctx, "XAUTOCLAIM", b.topic, b.group, b.consumer, b.claimIdleMS, b.claimCursor, "COUNT", 1))
			if err != nil {
				return Message{}, err
			}
			if len(page) < 2 {
				return Message{}, errors.New("invalid XAUTOCLAIM reply")
			}
			cursor, err := redis.String(page[0], nil)
			if err != nil || cursor == "" || (cursor != "0-0" && cursor == b.claimCursor) {
				return Message{}, errors.New("invalid XAUTOCLAIM cursor")
			}
			entries, err := redis.Values(page[1], nil)
			if err != nil {
				return Message{}, err
			}
			b.claimCursor = cursor
			if cursor == "0-0" {
				b.nextClaim = time.Now().Add(5 * time.Second)
			}
			if len(entries) > 0 {
				return streamMessage(entries[0], b.topic)
			}
			if cursor != "0-0" {
				continue
			}
		}
		streams, err := redis.Values(redis.DoContext(c, ctx, "XREADGROUP", "GROUP", b.group, b.consumer, "COUNT", 1, "BLOCK", 1000, "STREAMS", b.topic, ">"))
		if errors.Is(err, redis.ErrNil) {
			continue
		}
		if err != nil {
			return Message{}, err
		}
		if len(streams) != 1 {
			return Message{}, errors.New("invalid XREADGROUP stream count")
		}
		stream, err := redis.Values(streams[0], nil)
		if err != nil || len(stream) != 2 {
			return Message{}, errors.New("invalid XREADGROUP reply")
		}
		entries, err := redis.Values(stream[1], nil)
		if err != nil || len(entries) != 1 {
			return Message{}, errors.New("invalid XREADGROUP entry count")
		}
		return streamMessage(entries[0], b.topic)
	}
	return Message{}, ctx.Err()
}

func (b *RedisBroker) Receive(ctx context.Context) (Message, error) {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()
	for {
		if b.closed.Load() {
			return Message{}, ErrEndOfStream
		}
		c, err := b.pool.GetContext(ctx)
		if err == nil {
			msg, readErr := b.read(ctx, c)
			broken := c.Err() != nil
			_ = c.Close()
			if ctx.Err() != nil && readErr != nil {
				return Message{}, ctx.Err()
			}
			if readErr == nil || (!broken && !strings.HasPrefix(readErr.Error(), "NOGROUP ")) {
				return msg, readErr
			}
		} else {
			var serverErr redis.Error
			if errors.As(err, &serverErr) || errors.Is(err, redis.ErrPoolExhausted) {
				return Message{}, err
			}
		}
		b.groupReady = false
		if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
			return Message{}, err
		}
	}
}

func (b *RedisBroker) Ack(ctx context.Context, msg Message) error {
	// Only XACK is idempotent. Never repeat an ambiguous XADD.
	for attempt := 0; ; attempt++ {
		c, err := b.pool.GetContext(ctx)
		if err != nil {
			return err
		}
		_, err = redis.Int(redis.DoContext(c, ctx, "XACK", b.topic, b.group, msg.ID))
		broken := c.Err() != nil
		_ = c.Close()
		if err == nil || !broken || attempt > 0 || ctx.Err() != nil {
			return err
		}
	}
}

func (b *RedisBroker) Nack(ctx context.Context, msg Message, requeue bool) error {
	if requeue {
		return nil
	} // Keep pending for XAUTOCLAIM.
	return b.Ack(ctx, msg)
}

func (b *RedisBroker) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	c, err := b.pool.GetContext(ctx)
	if err != nil {
		return err
	}
	defer c.Close()
	args := []any{b.topic + ":dlq", "*", "id", msg.ID, "topic", msg.Topic, "reason", reason, "payload", msg.Payload}
	if msg.EventID != "" {
		args = append(args, "event_id", msg.EventID)
	}
	_, err = redis.String(redis.DoContext(c, ctx, "XADD", args...))
	return err
}
