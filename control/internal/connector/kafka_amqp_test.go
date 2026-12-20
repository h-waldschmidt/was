package connector

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestAMQPBrokerHandshakeDeliverAckAndDLQ(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var ackedTags []uint64
	var nackedTags []uint64
	var dlqBodies []string

	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		var proto [8]byte
		if _, err := io.ReadFull(c, proto[:]); err != nil {
			return
		}
		// Handshake: Start -> StartOk -> Tune -> TuneOk -> Open -> OpenOk -> Ch.Open -> Ch.OpenOk -> Consume -> ConsumeOk
		_ = writeAMQPFrame(c, amqpFrameMethod, 0, amqpMethodPayload(10, 10, []byte("\x00\x09\x00\x00\x00\x00\x00\x00\x00\x05PLAIN\x00\x00\x00\x05en_US")))
		_, _, _, _ = readAMQPFrame(c) // StartOk
		_ = writeAMQPFrame(c, amqpFrameMethod, 0, amqpMethodPayload(10, 30, []byte{0, 32, 0, 2, 0, 0, 0, 10}))
		_, _, _, _ = readAMQPFrame(c) // TuneOk
		_, _, _, _ = readAMQPFrame(c) // Open
		_ = writeAMQPFrame(c, amqpFrameMethod, 0, amqpMethodPayload(10, 41, []byte{0}))
		_, _, _, _ = readAMQPFrame(c) // Channel.Open
		_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(20, 11, make([]byte, 4)))
		_, _, _, _ = readAMQPFrame(c) // Basic.Qos
		_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(60, 11, nil))
		_, _, _, _ = readAMQPFrame(c) // Confirm.Select
		_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(85, 11, nil))
		_, _, _, _ = readAMQPFrame(c) // Basic.Consume
		_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(60, 21, []byte("\x04ctag")))

		// Deliver two messages: tag 1 (good) and tag 2 (bad -> DLQ).
		sendDeliver := func(tag uint64, body string) {
			var del bytes.Buffer
			appendShortStr(&del, "ctag")
			_ = binary.Write(&del, binary.BigEndian, tag)
			del.WriteByte(0)
			appendShortStr(&del, "")
			appendShortStr(&del, "jobs")
			_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(60, 60, del.Bytes()))
			var hdr bytes.Buffer
			_ = binary.Write(&hdr, binary.BigEndian, uint16(60))
			_ = binary.Write(&hdr, binary.BigEndian, uint16(0))
			_ = binary.Write(&hdr, binary.BigEndian, uint64(len(body)))
			_ = binary.Write(&hdr, binary.BigEndian, uint16(0))
			_ = writeAMQPFrame(c, amqpFrameHeader, 1, hdr.Bytes())
			_ = writeAMQPFrame(c, amqpFrameBody, 1, []byte(body))
		}
		sendDeliver(1, "good-amqp")
		sendDeliver(2, "bad-amqp")

		// Read client Ack / PublishDLQ / Ack frames.
		for {
			ft, _, p, err := readAMQPFrame(c)
			if err != nil {
				return
			}
			if ft == amqpFrameMethod && len(p) >= 4 {
				cls := binary.BigEndian.Uint16(p[0:2])
				meth := binary.BigEndian.Uint16(p[2:4])
				switch {
				case cls == 60 && meth == 80: // Basic.Ack
					tag := binary.BigEndian.Uint64(p[4:12])
					mu.Lock()
					ackedTags = append(ackedTags, tag)
					mu.Unlock()
				case cls == 60 && meth == 120: // Basic.Nack
					tag := binary.BigEndian.Uint64(p[4:12])
					mu.Lock()
					nackedTags = append(nackedTags, tag)
					mu.Unlock()
				}
			} else if ft == amqpFrameBody {
				mu.Lock()
				dlqBodies = append(dlqBodies, string(p))
				_ = writeAMQPFrame(c, amqpFrameMethod, 1, amqpMethodPayload(60, 80, []byte{0, 0, 0, 0, 0, 0, 0, 1, 0}))
				mu.Unlock()
			}
		}
	}()

	ab, err := NewAMQPBroker(ln.Addr().String(), "jobs", "guest", "guest", "/")
	if err != nil {
		t.Fatal(err)
	}
	defer ab.Close()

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
		if strings.Contains(string(body), "bad-amqp") {
			return &http.Response{StatusCode: 422, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("trap"))}, nil
		}
		return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"status":"ok"}`))}, nil
	})}

	d, err := NewDispatcher(ab, Config{Target: "shm://a", Function: "upper", Client: client})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if d.Stats.Acked.Load() != 1 || d.Stats.DLQed.Load() != 1 {
		t.Fatalf("unexpected amqp stats: acked=%d dlqed=%d", d.Stats.Acked.Load(), d.Stats.DLQed.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(ackedTags) != 2 || ackedTags[0] != 1 || ackedTags[1] != 2 {
		t.Fatalf("expected acked tags 1 and 2, got %v", ackedTags)
	}
	if len(nackedTags) != 0 {
		t.Fatalf("expected no nacks after explicit DLQ publish, got %v", nackedTags)
	}
	if len(dlqBodies) != 1 || dlqBodies[0] != "bad-amqp" {
		t.Fatalf("expected bad-amqp in DLQ publish, got %v", dlqBodies)
	}
}

func TestAMQPUnroutableDLQ(t *testing.T) {
	for _, tc := range []struct{ ack, returned, wantErr bool }{
		{true, false, false}, {true, true, true}, {false, false, true},
	} {
		confirmations := make(chan amqp.Confirmation, 1)
		returns := make(chan amqp.Return, 1)
		if tc.returned {
			returns <- amqp.Return{ReplyText: "NO_ROUTE"}
		}
		confirmations <- amqp.Confirmation{Ack: tc.ack, DeliveryTag: 1}
		err := confirmDelivery(context.Background(), 1, confirmations, returns)
		if (err != nil) != tc.wantErr {
			t.Errorf("confirmation %+v: %v", tc, err)
		}
	}
}

// Wire helpers for the fake broker only.
const (
	amqpFrameMethod  byte = 1
	amqpFrameHeader  byte = 2
	amqpFrameBody    byte = 3
	amqpFrameEnd     byte = 0xCE
	amqpMaxFrameSize      = 1 << 20
)

func writeAMQPFrame(w io.Writer, frameType byte, channel uint16, payload []byte) error {
	var hdr [7]byte
	hdr[0] = frameType
	binary.BigEndian.PutUint16(hdr[1:3], channel)
	binary.BigEndian.PutUint32(hdr[3:7], uint32(len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	_, err := w.Write([]byte{amqpFrameEnd})
	return err
}

func readAMQPFrame(r io.Reader) (byte, uint16, []byte, error) {
	var hdr [7]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, 0, nil, err
	}
	ftype := hdr[0]
	ch := binary.BigEndian.Uint16(hdr[1:3])
	sz := binary.BigEndian.Uint32(hdr[3:7])
	if sz > amqpMaxFrameSize {
		return 0, 0, nil, fmt.Errorf("amqp frame too large: %d", sz)
	}
	buf := make([]byte, sz+1)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, 0, nil, err
	}
	if buf[sz] != amqpFrameEnd {
		return 0, 0, nil, errors.New("invalid amqp frame end byte")
	}
	return ftype, ch, buf[:sz], nil
}

func appendShortStr(buf *bytes.Buffer, s string) {
	buf.WriteByte(byte(len(s)))
	buf.WriteString(s)
}

func amqpMethodPayload(classID, methodID uint16, args []byte) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.BigEndian, classID)
	_ = binary.Write(&buf, binary.BigEndian, methodID)
	buf.Write(args)
	return buf.Bytes()
}

func TestKafkaConsumerPolicy(t *testing.T) {
	for _, managed := range []bool{false, true} {
		b, err := newKafkaBroker("127.0.0.1:0", "jobs", "workers", 0, managed)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()
		get := b.client.OptValue
		if got := get(kgo.ConsumeResetOffset); got != kgo.NewOffset().AtStart() {
			t.Errorf("managed=%t: unexpected offset reset %v", managed, got)
		}
		if get(kgo.ProducerLinger) != time.Duration(0) || get(kgo.MaxBufferedRecords) != int64(1) {
			t.Errorf("managed=%t: dead letters must be sent individually without delay", managed)
		}
		if managed {
			if get(kgo.ConsumerGroup) != "workers" || get(kgo.DisableAutoCommit) != true || get(kgo.BlockRebalanceOnPoll) != true {
				t.Error("managed delivery requires group ownership through explicit commit")
			}
		} else if get(kgo.ConsumerGroup) != "" {
			t.Error("manual partition assignment must not join the group")
		}
	}
}

func TestKafkaOffsetDisconnectIsAnError(t *testing.T) {
	// Exercise the real offset lookup without waiting for network retries.
	client, err := kgo.NewClient(kgo.SeedBrokers("localhost:9092"), kgo.RequestRetries(0),
		kgo.Dialer(func(context.Context, string, string) (net.Conn, error) {
			return nil, io.EOF
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	b := &KafkaBroker{client: client, admin: kadm.NewClient(client), group: "group", topic: "jobs"}
	d, err := NewDispatcher(b, Config{Target: "shm://worker", Function: "f"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err = d.Run(ctx); !errors.Is(err, io.EOF) || !strings.Contains(err.Error(), "fetch Kafka group offsets") {
		t.Fatalf("expected Kafka offset failure, got %v", err)
	}
	if b.started || b.pending != nil || d.Stats.Processed.Load() != 0 {
		t.Fatal("consumed records without knowing the committed offset")
	}
}

func TestKafkaSettlementRequiresPendingRecord(t *testing.T) {
	b := KafkaBroker{topic: "x", pending: &kgo.Record{Topic: "x", Offset: 4}}
	for _, msg := range []Message{{Topic: "x", ID: "3"}, {Topic: "other", ID: "4"}} {
		if err := b.Ack(context.Background(), msg); err == nil {
			t.Fatal("accepted stale acknowledgement")
		}
	}
	if _, err := b.delivery(Message{Topic: "x", ID: "4"}); err != nil {
		t.Fatal(err)
	}
}

func TestKafkaLateConfirmation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var confirm func(*kgo.Record, error)
	err := confirmKafkaDLQ(ctx, &kgo.Record{}, func(_ context.Context, _ *kgo.Record, cb func(*kgo.Record, error)) {
		confirm = cb
		cancel()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected result: %v", err)
	}
	done := make(chan struct{})
	go func() { confirm(nil, nil); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("late callback blocked the producer")
	}
}

func TestManagedKafkaDelivery(t *testing.T) {
	b := &KafkaBroker{managed: true, topic: "t", pending: &kgo.Record{Topic: "t", Partition: 2, Offset: 4}, handle: &kafkaDelivery{2}}
	cfg := Config{Target: "shm://a", Function: "process", ABI: "bytes"}
	if _, err := NewDispatcher(b, cfg); err == nil {
		t.Fatal("missing source")
	}
	cfg.EventSource = "jobs"
	cfg.MaxRetries = 4
	if _, err := NewDispatcher(b, cfg); err == nil {
		t.Fatal("retry budget exceeds group policy")
	}
	cfg.MaxRetries = 3
	if _, err := NewDispatcher(b, cfg); err != nil {
		t.Fatal(err)
	}
	msg := Message{Topic: "t", ID: "4", kafka: b.handle}
	if _, err := b.delivery(msg); err != nil {
		t.Fatal(err)
	}
	if id := b.eventID("jobs", msg); id != "v1:jobs:kafka:dA:2:4" {
		t.Fatal(id)
	}
	for _, p := range []int32{0, 2} {
		msg.kafka = &kafkaDelivery{p}
		if _, err := b.delivery(msg); err == nil {
			t.Fatal("stale handle accepted")
		}
	}
}
