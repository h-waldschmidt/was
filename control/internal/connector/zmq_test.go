//go:build zmq

package connector

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/pebbe/zmq4"
)

func TestZMQBrokerPullAndDLQ(t *testing.T) {
	push, err := zmq4.NewSocket(zmq4.PUSH)
	if err != nil {
		t.Fatal(err)
	}
	defer push.Close()
	if err = push.Bind("tcp://127.0.0.1:*"); err != nil {
		t.Fatal(err)
	}
	addr, err := push.GetLastEndpoint()
	if err != nil {
		t.Fatal(err)
	}
	var dlqBuf bytes.Buffer
	zb, err := NewZMQBroker(strings.TrimPrefix(addr, "tcp://"), "events", &dlqBuf)
	if err != nil {
		t.Fatal(err)
	}
	defer zb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	push.SetSndtimeo(time.Second)
	if _, err = push.Send("zmq-good", 0); err != nil {
		t.Fatal(err)
	}
	if _, err = push.SendMessage("envelope", "zmq-bad"); err != nil {
		t.Fatal(err)
	}
	var seen int
	client := &http.Client{Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		seen++
		if seen == 2 {
			go func() {
				time.Sleep(30 * time.Millisecond)
				cancel()
			}()
		}
		if strings.Contains(string(body), "zmq-bad") {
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
		t.Fatalf("unexpected zmq stats: acked=%d dlqed=%d", d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	if !strings.Contains(dlqBuf.String(), "zmq-bad") {
		t.Fatalf("expected zmq-bad in DLQ output, got %q", dlqBuf.String())
	}
}
