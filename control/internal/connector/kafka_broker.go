package connector

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Each poll gets a unique handle, even when re-reading the same offset.
type kafkaDelivery struct{ partition int32 }

// Each dispatcher processes one record at a time. Assignment is either
// explicit or managed by Kafka, never both for the same group.
type KafkaBroker struct {
	client       *kgo.Client
	admin        *kadm.Client
	topic, group string
	partition    int32
	started      bool
	pending      *kgo.Record
	managed      bool
	handle       *kafkaDelivery
}

func NewKafkaBroker(addr, topic, group string, partition int32) (*KafkaBroker, error) {
	return newKafkaBroker(addr, topic, group, partition, false)
}

func NewKafkaGroupBroker(addr, topic, group string) (*KafkaBroker, error) {
	if group == "" {
		return nil, errors.New("managed Kafka requires a group")
	}
	return newKafkaBroker(addr, topic, group, 0, true)
}

func newKafkaBroker(addr, topic, group string, partition int32, managed bool) (*KafkaBroker, error) {
	addr, secure := strings.CutPrefix(addr, "kafkas://")
	host, _, err := net.SplitHostPort(addr)
	if err != nil || host == "" || partition < 0 || len(topic) > 245 || len(group) > 1024 {
		return nil, errors.New("invalid kafka address, partition, topic or group")
	}
	if topic == "" {
		topic = "events"
	}
	if group == "" {
		group = "was-group"
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(addr), kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(4 << 20), kgo.FetchMaxPartitionBytes(1 << 20), kgo.FetchMaxWait(200 * time.Millisecond),
		// Dead letters are confirmed one at a time, so there is no batch to wait for.
		kgo.ProducerLinger(0), kgo.MaxBufferedRecords(1), kgo.RecordDeliveryTimeout(5 * time.Second),
	}
	if secure {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}))
	}
	if managed {
		// Hold assignment only through the current delivery. Four 10s calls,
		// three 10s backoffs and DLQ/commit fit inside the rebalance window.
		opts = append(opts, kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
			kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.RebalanceTimeout(2*time.Minute))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaBroker{client: cl, admin: kadm.NewClient(cl), topic: topic, group: group, partition: partition,
		managed: managed, started: managed}, nil
}

func (b *KafkaBroker) Close() { b.client.CloseAllowingRebalance() }

func (b *KafkaBroker) release() {
	b.pending, b.handle = nil, nil
	if b.managed {
		b.client.AllowRebalance()
	}
}

func (b *KafkaBroker) Receive(ctx context.Context) (Message, error) {
	if b.pending != nil {
		return Message{}, errors.New("unsettled kafka delivery")
	}
	if !b.started {
		offsets, err := b.admin.FetchOffsets(ctx, b.group)
		if err != nil {
			return Message{}, fmt.Errorf("fetch Kafka group offsets: %w", err)
		}
		start := kgo.NewOffset().AtStart()
		if saved, ok := offsets.Lookup(b.topic, b.partition); ok {
			if saved.Err != nil {
				return Message{}, fmt.Errorf("read Kafka partition offset: %w", saved.Err)
			}
			if saved.At >= 0 {
				start = start.At(saved.At)
			}
		}
		b.client.AddConsumePartitions(map[string]map[int32]kgo.Offset{b.topic: {b.partition: start}})
		b.started = true
	}
	for {
		fs := b.client.PollRecords(ctx, 1)
		if err := fs.Err(); err != nil {
			b.release()
			return Message{}, fmt.Errorf("poll Kafka records: %w", err)
		}
		it := fs.RecordIter()
		if it.Done() {
			b.release()
			continue
		}
		r := it.Next()
		b.pending = r
		b.handle = &kafkaDelivery{partition: r.Partition}
		msg := Message{Topic: r.Topic, ID: strconv.FormatInt(r.Offset, 10), Payload: r.Value, kafka: b.handle}
		for _, h := range r.Headers {
			if h.Key == "traceparent" {
				msg.Traceparent = string(h.Value)
			}
		}
		return msg, nil
	}
}

func (b *KafkaBroker) delivery(msg Message) (*kgo.Record, error) {
	r := b.pending
	if r == nil || msg.kafka != b.handle || msg.Topic != b.topic || msg.ID != strconv.FormatInt(r.Offset, 10) {
		return nil, errors.New("stale kafka delivery")
	}
	return r, nil
}

func (b *KafkaBroker) Ack(ctx context.Context, msg Message) error {
	r, err := b.delivery(msg)
	if err != nil {
		return err
	}
	if b.managed {
		if err := b.client.CommitRecords(ctx, r); err != nil {
			return fmt.Errorf("commit Kafka group offset: %w", err)
		}
		b.release()
		return nil
	}
	offsets := kadm.OffsetsList{{Topic: r.Topic, Partition: r.Partition, At: r.Offset + 1, LeaderEpoch: r.LeaderEpoch}}.Offsets()
	result, err := b.admin.CommitOffsets(ctx, b.group, offsets)
	if err != nil {
		return err
	}
	confirmation, ok := result.Lookup(r.Topic, r.Partition)
	if !ok {
		return errors.New("missing kafka partition confirmation")
	}
	if confirmation.Err != nil {
		return confirmation.Err
	}
	b.release()
	return nil
}

func (b *KafkaBroker) Nack(ctx context.Context, msg Message, requeue bool) error {
	if !requeue {
		return b.Ack(ctx, msg)
	}
	r, err := b.delivery(msg)
	if err != nil {
		return err
	}
	b.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{r.Topic: {r.Partition: {Epoch: r.LeaderEpoch, Offset: r.Offset}}})
	b.release()
	return nil
}

func (b *KafkaBroker) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	r, err := b.delivery(msg)
	if err != nil {
		return err
	}
	headers := []kgo.RecordHeader{{Key: "was-error", Value: []byte(reason[:min(len(reason), 1024)])}}
	if msg.EventID != "" {
		headers = append(headers, kgo.RecordHeader{Key: "was-event-id", Value: []byte(msg.EventID)})
	}
	dlq := &kgo.Record{Topic: b.topic + ".dlq", Key: []byte(fmt.Sprintf("%d:%d", r.Partition, r.Offset)), Value: r.Value, Headers: headers}
	return confirmKafkaDLQ(ctx, dlq, b.client.TryProduce)
}

func confirmKafkaDLQ(ctx context.Context, dlq *kgo.Record, send func(context.Context, *kgo.Record, func(*kgo.Record, error))) error {
	// The client can finish an in-flight idempotent write after the
	// deadline. Never commit the original on an uncertain confirmation.
	done := make(chan error, 1)
	send(ctx, dlq, func(_ *kgo.Record, err error) { done <- err })
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("unknown Kafka dead-letter outcome: %w", ctx.Err())
	}
}
