package connector

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func requireDelivery(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Run only against the fresh two-partition topic from tests/broker_delivery.py.
func TestRealKafkaRecovery(t *testing.T) {
	addr := os.Getenv("WAS_TEST_KAFKA")
	if addr == "" {
		t.Skip("requires disposable Kafka")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Second)
	defer cancel()
	const topic, group = "recovery", "processors"
	writer, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.TransactionalID("writer"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	requireDelivery(t, err)
	defer writer.Close()
	write := func(commit kgo.TransactionEndTry, values ...string) {
		t.Helper()
		requireDelivery(t, writer.BeginTransaction())
		for i, v := range values {
			requireDelivery(t, writer.ProduceSync(ctx, &kgo.Record{Topic: topic, Partition: int32(i), Value: []byte(v)}).FirstErr())
		}
		requireDelivery(t, writer.EndTransaction(ctx, commit))
	}
	open := func() *KafkaBroker {
		b, err := NewKafkaGroupBroker(addr, topic, group)
		requireDelivery(t, err)
		t.Cleanup(b.Close)
		return b
	}
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "sink.db"))
	requireDelivery(t, err)
	defer db.Close()
	_, err = db.Exec("CREATE TABLE effects(id TEXT PRIMARY KEY, payload BLOB NOT NULL)")
	requireDelivery(t, err)
	effect := func(b *KafkaBroker, m Message, want int64) string {
		t.Helper()
		id := b.eventID("site1", m)
		result, err := db.ExecContext(ctx, "INSERT INTO effects VALUES (?,?) ON CONFLICT(id) DO NOTHING", id, m.Payload)
		requireDelivery(t, err)
		n, err := result.RowsAffected()
		requireDelivery(t, err)
		if n != want {
			t.Fatalf("effect %q applied %d times, expected %d", id, n, want)
		}
		return id
	}

	write(kgo.TryAbort, "aborted")
	write(kgo.TryCommit, "paid")
	first := open()
	m, err := first.Receive(ctx)
	requireDelivery(t, err)
	if string(m.Payload) != "paid" {
		t.Fatalf("saw uncommitted record %q", m.Payload)
	}
	id := effect(first, m, 1)
	// Interrupt between committing the external effect and sending the ACK.
	first.Close()
	survivor := open()
	replay, err := survivor.Receive(ctx)
	requireDelivery(t, err)
	if string(replay.Payload) != "paid" || effect(survivor, replay, 0) != id {
		t.Fatal("lost event identity on replay")
	}
	requireDelivery(t, survivor.Ack(ctx, replay))

	type result struct {
		b   *KafkaBroker
		msg Message
		err error
	}
	results := make(chan result, 2)
	poll := func(b *KafkaBroker) {
		go func() { m, err := b.Receive(ctx); results <- result{b, m, err} }()
	}
	joiner := open()
	poll(joiner)
	poll(survivor)
	admin := kadm.NewClient(writer)
	for {
		groups, err := admin.DescribeGroups(ctx, group)
		requireDelivery(t, err)
		g := groups[group]
		if g.State == "Stable" && len(g.Members) == 2 && len(g.AssignedPartitions()[topic]) == 2 {
			shared := true
			for _, member := range g.Members {
				a, ok := member.Assigned.AsConsumer()
				shared = shared && ok && len(a.Topics) == 1 && len(a.Topics[0].Partitions) == 1
			}
			if shared {
				break
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("group never shared ownership: %v", g.State)
		case <-time.After(100 * time.Millisecond):
		}
	}
	apply := func(r result, want []string) {
		requireDelivery(t, r.err)
		p := r.msg.kafka.partition
		if p < 0 || p >= 2 || want[p] == "" || string(r.msg.Payload) != want[p] {
			t.Fatalf("unexpected partition %d payload %q", p, r.msg.Payload)
		}
		want[p] = ""
		effect(r.b, r.msg, 1)
		requireDelivery(t, r.b.Ack(ctx, r.msg))
	}
	batch := []string{"debit", "credit"}
	write(kgo.TryCommit, batch...)
	for range 2 {
		apply(<-results, batch)
	}
	joiner.Close()
	batch = []string{"debit-2", "credit-2"}
	write(kgo.TryCommit, batch...)
	for range 2 {
		m, err := survivor.Receive(ctx)
		apply(result{survivor, m, err}, batch)
	}
	var count int
	requireDelivery(t, db.QueryRow("SELECT count(*) FROM effects").Scan(&count))
	if count != 5 {
		t.Fatalf("%d effects, expected 5", count)
	}
}
