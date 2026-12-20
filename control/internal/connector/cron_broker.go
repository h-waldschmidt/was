package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/robfig/cron/v3"
)

// CronSchedule represents either a fixed interval (@every <dur>) or a standard
// 5-field cron expression (minute hour day-of-month month day-of-week).
type CronSchedule struct {
	interval time.Duration
	calendar cron.Schedule
	weekdays cron.Schedule
}

// ParseCron parses "@every <duration>" (min 10ms) or a 5-field cron expression.
func ParseCron(expr string) (*CronSchedule, error) {
	expr = strings.TrimSpace(expr)
	if rest, ok := strings.CutPrefix(expr, "@every "); ok {
		d, err := time.ParseDuration(strings.TrimSpace(rest))
		if err != nil {
			return nil, fmt.Errorf("invalid @every duration: %w", err)
		}
		if d < 10*time.Millisecond {
			return nil, errors.New("@every duration must be at least 10ms")
		}
		return &CronSchedule{interval: d}, nil
	}
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("expected 5 cron fields or '@every <dur>', got %q", expr)
	}
	// WAS has always required both day fields to match. A single standard
	// cron expression would use OR when both fields are restricted.
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	calendar, err := parser.Parse(strings.Join(fields[:4], " ") + " *")
	if err != nil {
		return nil, err
	}
	days := strings.Split(fields[4], ",")
	for i, day := range days {
		if day == "7" {
			days[i] = "0"
		}
	}
	weekdays, err := parser.Parse("* * * * " + strings.Join(days, ","))
	if err != nil {
		return nil, err
	}
	s := &CronSchedule{calendar: calendar, weekdays: weekdays}
	if s.Next(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
		return nil, fmt.Errorf("cron schedule %q has no match within four years", expr)
	}
	return s, nil
}

func (s *CronSchedule) Next(from time.Time) time.Time {
	if s.interval > 0 {
		return from.Add(s.interval)
	}
	limit := from.AddDate(4, 0, 0)
	for next := s.calendar.Next(from); !next.IsZero() && !next.After(limit); {
		// Next is exclusive. Advance directly to the next permitted weekday.
		allowed := s.weekdays.Next(next.Add(-time.Second))
		if allowed.IsZero() || allowed.Equal(next) {
			return allowed
		}
		next = s.calendar.Next(allowed.Add(-time.Second))
	}
	return time.Time{}
}

// CronBroker emits scheduled trigger messages on a CronSchedule.
type CronBroker struct {
	sched    *CronSchedule
	topic    string
	payload  []byte
	dlqOut   io.Writer
	rxMu     sync.Mutex
	lastFire time.Time
	dlqMu    sync.Mutex
	seq      atomic.Uint64
}

// NewCronBroker constructs a Broker that fires payload according to expr.
func NewCronBroker(expr, topic string, payload []byte, dlqOut io.Writer) (*CronBroker, error) {
	sched, err := ParseCron(expr)
	if err != nil {
		return nil, err
	}
	if topic == "" {
		topic = "cron"
	}
	if dlqOut == nil {
		dlqOut = io.Discard
	}
	return &CronBroker{
		sched:   sched,
		topic:   topic,
		payload: append([]byte(nil), payload...),
		dlqOut:  dlqOut,
	}, nil
}

func (b *CronBroker) Receive(ctx context.Context) (Message, error) {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()
	base := time.Now()
	if b.lastFire.After(base) {
		base = b.lastFire
	}
	next := b.sched.Next(base)
	if next.IsZero() {
		return Message{}, ErrEndOfStream
	}
	wait := time.Until(next)
	if wait < 0 {
		wait = 0
	}
	timer := time.NewTimer(wait)
	select {
	case <-ctx.Done():
		timer.Stop()
		return Message{}, ctx.Err()
	case <-timer.C:
		b.lastFire = next
		n := b.seq.Add(1)
		return Message{
			ID:      fmt.Sprintf("%s-%d", b.topic, n),
			Topic:   b.topic,
			Payload: append([]byte(nil), b.payload...),
		}, nil
	}
}

func (b *CronBroker) Ack(context.Context, Message) error        { return nil }
func (b *CronBroker) Nack(context.Context, Message, bool) error { return nil }

func (b *CronBroker) PublishDLQ(_ context.Context, msg Message, reason string) error {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	return json.NewEncoder(b.dlqOut).Encode(map[string]any{
		"dlq":     true,
		"id":      msg.ID,
		"topic":   msg.Topic,
		"reason":  reason,
		"payload": string(msg.Payload),
	})
}
