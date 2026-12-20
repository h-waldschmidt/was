package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kgo"
)

type testConsumer interface {
	Broker
	eventOrigin
	Close()
}

type testFeed struct {
	open func() (testConsumer, error)
	send func(context.Context, string) error
}

// Only the test process instruments requests. Copy the reply to check the
// output and worker clock intervals after the actual dispatcher settles it.
type deliveryProbe struct {
	http.RoundTripper
	start, end time.Time
	reply      []byte
}

func (p *deliveryProbe) RoundTrip(req *http.Request) (*http.Response, error) {
	p.start = time.Now()
	res, err := p.RoundTripper.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	p.reply, err = io.ReadAll(io.LimitReader(res.Body, 512<<10))
	res.Body.Close()
	p.end = time.Now()
	if err != nil {
		return nil, err
	}
	res.Body = io.NopCloser(bytes.NewReader(p.reply))
	return res, nil
}

func deliveryFeed(t *testing.T, name string) testFeed {
	addr := os.Getenv("WAS_TEST_" + name)
	const topic = "timing"
	switch name {
	case "REDIS":
		conn, err := redis.Dial("tcp", addr, redis.DialReadTimeout(3*time.Second), redis.DialWriteTimeout(3*time.Second))
		requireDelivery(t, err)
		t.Cleanup(func() { conn.Close() })
		return testFeed{
			open: func() (testConsumer, error) { return NewRedisBrokerWithOptions(addr, topic, "timing", "test", "", 1) },
			send: func(ctx context.Context, s string) error {
				_, err := redis.DoContext(conn, ctx, "XADD", topic, "*", "payload", s)
				return err
			},
		}
	case "AMQP":
		conn, err := amqp.Dial("amqp://guest:guest@" + addr + "/")
		requireDelivery(t, err)
		t.Cleanup(func() { conn.Close() })
		ch, err := conn.Channel()
		requireDelivery(t, err)
		_, err = ch.QueueDeclare(topic, true, false, false, false, nil)
		requireDelivery(t, err)
		return testFeed{
			open: func() (testConsumer, error) { return NewAMQPBroker(addr, topic, "guest", "guest", "/") },
			send: func(ctx context.Context, s string) error {
				return ch.PublishWithContext(ctx, "", topic, true, false, amqp.Publishing{DeliveryMode: amqp.Persistent, MessageId: s, Body: []byte(s)})
			},
		}
	case "KAFKA":
		cl, err := kgo.NewClient(kgo.SeedBrokers(addr))
		requireDelivery(t, err)
		t.Cleanup(cl.Close)
		return testFeed{
			open: func() (testConsumer, error) { return NewKafkaBroker(addr, topic, "timing", 0) },
			send: func(ctx context.Context, s string) error {
				return cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte(s)}).FirstErr()
			},
		}
	}
	t.Fatal("unknown feed")
	return testFeed{}
}

func TestRealDelivery(t *testing.T) {
	target := os.Getenv("WAS_TEST_WORKER")
	if target == "" {
		t.Skip("requires disposable brokers and worker")
	}
	samples, err := strconv.Atoi(os.Getenv("WAS_TEST_SAMPLES"))
	requireDelivery(t, err)
	if samples < 1 || samples > 10000 {
		t.Fatal("expected 1..10000 samples")
	}
	for _, name := range []string{"REDIS", "AMQP", "KAFKA"} {
		t.Run(name, func(t *testing.T) {
			feed := deliveryFeed(t, name)
			var b testConsumer
			var d *Dispatcher
			var probe *deliveryProbe
			closeSession := func() {
				if b != nil {
					b.Close()
					b = nil
				}
				if probe != nil {
					(&http.Client{Transport: probe.RoundTripper}).CloseIdleConnections()
					probe = nil
				}
			}
			defer closeSession()
			open := func() {
				var err error
				b, err = feed.open()
				requireDelivery(t, err)
				d, err = NewDispatcher(b, Config{Target: target, Function: "inc", ABI: "i32"})
				requireDelivery(t, err)
				probe = &deliveryProbe{RoundTripper: d.cfg.Client.Transport}
				d.cfg.Client.Transport = probe
			}
			open()
			seq := 0
			measure := func(phase string) {
				ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
				defer cancel()
				seq++
				value := strconv.Itoa(seq)
				start := time.Now()
				requireDelivery(t, feed.send(ctx, value))
				sent := time.Now()
				if phase == "reconnect" {
					closeSession()
					open()
				}
				m, err := b.Receive(ctx)
				requireDelivery(t, err)
				id := b.eventID("measurement", m)
				if phase == "replay" {
					// Drop the consumer with an unsettled message. Time the
					// replacement independently of the first delivery.
					closeSession()
					if name == "REDIS" {
						time.Sleep(2 * time.Millisecond)
					}
					start = time.Now()
					sent = start
					open()
					m, err = b.Receive(ctx)
					requireDelivery(t, err)
					if id == "" || b.eventID("measurement", m) != id {
						t.Fatal("identity changed on replay")
					}
				}
				received := time.Now()
				if string(m.Payload) != value {
					t.Fatalf("expected %s, got %q", value, m.Payload)
				}
				acked := d.Stats.Acked.Load()
				requireDelivery(t, d.handleMessage(ctx, m))
				done := time.Now()
				var result struct {
					Output    int
					Elapsed   int64 `json:"elapsed_ns"`
					Execution int64 `json:"execution_ns"`
				}
				requireDelivery(t, json.Unmarshal(probe.reply, &result))
				if result.Output != seq+1 || result.Elapsed < result.Execution || result.Execution <= 0 || d.Stats.Acked.Load() != acked+1 {
					t.Fatalf("unexpected response or settlement: %s", probe.reply)
				}
				if phase == "warmup" {
					return
				}
				row, err := json.Marshal(map[string]any{
					"broker": name, "phase": phase, "publish_ns": sent.Sub(start),
					"receive_ns": received.Sub(sent), "dispatch_ns": probe.start.Sub(received),
					"invoke_ns": probe.end.Sub(probe.start), "worker_wait_ns": result.Elapsed - result.Execution,
					"execution_ns": result.Execution, "settle_ns": done.Sub(probe.end), "total_ns": done.Sub(start),
				})
				requireDelivery(t, err)
				fmt.Printf("DELIVERY %s\n", row)
			}
			for range 10 {
				measure("warmup")
			}
			for range samples {
				measure("steady")
			}
			for range 5 {
				measure("reconnect")
			}
			for range 5 {
				measure("replay")
			}
		})
	}
}
