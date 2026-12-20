package connector

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseCronAndNext(t *testing.T) {
	// Every 15 minutes on weekdays at 09:xx.
	s, err := ParseCron("*/15 9 * * 1-5")
	if err != nil {
		t.Fatal(err)
	}
	// 2026-12-19 is Saturday -> next match must be Monday 2026-12-21 09:00:00 UTC.
	sat := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	got := s.Next(sat)
	want := time.Date(2026, 12, 21, 9, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Next(sat) = %v, want %v", got, want)
	}
	got2 := s.Next(want)
	want2 := time.Date(2026, 12, 21, 9, 15, 0, 0, time.UTC)
	if !got2.Equal(want2) {
		t.Fatalf("Next(09:00) = %v, want %v", got2, want2)
	}

	// Reject invalid expressions (including impossible calendar dates like Feb 31).
	for _, bad := range []string{"", "* * *", "60 * * * *", "@every 1ms", "*/0 * * * *", "5-2 * * * *", "0 0 31 2 *"} {
		if _, err := ParseCron(bad); err == nil {
			t.Errorf("accepted invalid cron %q", bad)
		}
	}
}

func TestCronBrokerDispatchesScheduledTicks(t *testing.T) {
	cb, err := NewCronBroker("@every 15ms", "heartbeat", []byte("ping"), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) >= 2 {
			cancel()
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})}
	d, err := NewDispatcher(cb, Config{
		Target:   "shm://a",
		Function: "upper",
		Client:   client,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if d.Stats.Acked.Load() < 2 {
		t.Fatalf("expected at least 2 cron invocations, got %d", d.Stats.Acked.Load())
	}
}

func TestCronCompatibility(t *testing.T) {
	from := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for expression, want := range map[string]time.Time{
		"0 0 13 * 7":  time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC),
		"0 0 * * 7":   time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC),
		"0 0 29 2 *":  time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC),
		"@every 15ms": from.Add(15 * time.Millisecond),
	} {
		sched, err := ParseCron(expression)
		if err != nil {
			t.Fatal(err)
		}
		if got := sched.Next(from); !got.Equal(want) {
			t.Errorf("%s: got %v want %v", expression, got, want)
		}
	}
}
