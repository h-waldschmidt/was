package connector

import (
	"context"
	"fmt"
	"io"
	"iter"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tmaxmax/go-sse"
)

func TestZenohBrokerSSEAndDLQPut(t *testing.T) {
	var mu sync.Mutex
	var dlqPut string
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PUT" && r.URL.Path == "/was/events/dlq" {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			dlqPut = string(b)
			mu.Unlock()
			w.WriteHeader(200)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		fmt.Fprintf(w, "data: {\"key\":\"was/events\",\"value\":\"zenoh-good\",\"traceparent\":\"%s\"}\n\n", tp)
		fmt.Fprintf(w, "data: {\"key\":\"was/events\",\"value\":\"zenoh-bad\"}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	zb, err := NewZenohBroker(srv.URL, "was/events", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer zb.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var seen int
	var gotTP string
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		seen++
		if seen == 1 {
			gotTP = r.Header.Get("Traceparent")
		}
		if seen == 2 {
			go func() {
				time.Sleep(30 * time.Millisecond)
				cancel()
			}()
		}
		if strings.Contains(string(body), "zenoh-bad") {
			return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})}

	d, err := NewDispatcher(zb, Config{Target: "shm://a", Function: "upper", Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if d.Stats.Acked.Load() != 1 || d.Stats.DLQed.Load() != 1 {
		t.Fatalf("unexpected zenoh stats: acked=%d dlqed=%d", d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	if gotTP != tp {
		t.Fatalf("zenoh traceparent not forwarded: got %q want %q", gotTP, tp)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(dlqPut, "zenoh-bad") {
		t.Fatalf("expected zenoh-bad in DLQ PUT, got %q", dlqPut)
	}
}

func TestBMQBrokerPushConfirmAndDLQ(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var confirmed []string
	var dlqGUIDs []string

	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		openReq, err := readBMQFrame(c)
		if err != nil || openReq.Op != "open" {
			return
		}
		_ = writeBMQFrame(c, bmqFrame{Op: "open_ack", Queue: openReq.Queue})
		_ = writeBMQFrame(c, bmqFrame{Op: "push", GUID: "g-1", Payload: "bmq-good"})
		_ = writeBMQFrame(c, bmqFrame{Op: "push", GUID: "g-2", Payload: "bmq-bad"})
		for {
			f, err := readBMQFrame(c)
			if err != nil {
				return
			}
			mu.Lock()
			switch f.Op {
			case "confirm":
				confirmed = append(confirmed, f.GUID)
			case "put":
				dlqGUIDs = append(dlqGUIDs, f.GUID)
			}
			mu.Unlock()
		}
	}()

	bb, err := NewBMQBroker(ln.Addr().String(), "bmq://was/orders")
	if err != nil {
		t.Fatal(err)
	}
	defer bb.Close()

	ctx, cancel := context.WithCancel(context.Background())
	var seen int
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		seen++
		if seen == 2 {
			go func() {
				time.Sleep(40 * time.Millisecond)
				cancel()
			}()
		}
		if strings.Contains(string(body), "bmq-bad") {
			return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})}

	d, err := NewDispatcher(bb, Config{Target: "shm://a", Function: "upper", Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if d.Stats.Acked.Load() != 1 || d.Stats.DLQed.Load() != 1 {
		t.Fatalf("unexpected bmq stats: acked=%d dlqed=%d", d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(confirmed) != 1 || confirmed[0] != "g-1" {
		t.Fatalf("expected confirm g-1, got %v", confirmed)
	}
	if len(dlqGUIDs) != 1 || dlqGUIDs[0] != "g-2" {
		t.Fatalf("expected DLQ put g-2, got %v", dlqGUIDs)
	}
}

func TestZenohAggregateSSELimit(t *testing.T) {
	// All individual lines are within the line limit.
	stream := strings.Repeat("data: "+strings.Repeat("x", 8192)+"\n", 32) + "\n"
	b := ZenohBroker{}
	b.next, b.stop = iter.Pull2(sse.Read(strings.NewReader(stream), &sse.ReadConfig{MaxEventSize: 128 << 10}))
	if _, err := b.Receive(context.Background()); err == nil {
		t.Fatal("accepted oversized SSE event")
	}
}
