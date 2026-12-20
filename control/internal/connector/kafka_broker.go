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

// One dispatcher owns one explicit partition. The group stores offsets;
// operators must not run competing owners of the same partition.
type KafkaBroker struct {
	client       *kgo.Client
	admin        *kadm.Client
	topic, group string
	partition    int32
	started      bool
	pending      *kgo.Record
}

func NewKafkaBroker(addr, topic, group string, partition int32) (*KafkaBroker, error) {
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
	opts := []kgo.Opt{kgo.SeedBrokers(addr), kgo.FetchIsolationLevel(kgo.ReadCommitted()), kgo.FetchMaxBytes(4 << 20), kgo.FetchMaxPartitionBytes(1 << 20), kgo.FetchMaxWait(200 * time.Millisecond), kgo.MaxBufferedRecords(1), kgo.RecordDeliveryTimeout(5 * time.Second)}
	if secure {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS13}))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &KafkaBroker{client: cl, admin: kadm.NewClient(cl), topic: topic, group: group, partition: partition}, nil
}

func (b *KafkaBroker) Close() { b.client.Close() }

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
			return Message{}, fmt.Errorf("poll Kafka records: %w", err)
		}
		it := fs.RecordIter()
		if it.Done() {
			continue
		}
		r := it.Next()
		b.pending = r
		msg := Message{Topic: r.Topic, ID: strconv.FormatInt(r.Offset, 10), Payload: r.Value}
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
	if r == nil || msg.Topic != b.topic || msg.ID != strconv.FormatInt(r.Offset, 10) {
		return nil, errors.New("stale kafka delivery")
	}
	return r, nil
}

func (b *KafkaBroker) Ack(ctx context.Context, msg Message) error {
	r, err := b.delivery(msg)
	if err != nil {
		return err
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
	b.pending = nil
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
	b.pending = nil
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
	return b.client.ProduceSync(ctx, dlq).FirstErr()
}
