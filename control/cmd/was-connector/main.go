// Command was-connector bridges pluggable event/queue brokers into was-node
// over shared memory (shm://) or remote HTTP with ack/nack/retry/DLQ semantics.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/urfave/cli/v2"
	"golang.org/x/net/netutil"

	"was/control/internal/auth"
	"was/control/internal/connector"
)

// stdinBroker reads one message per line from an io.Reader (useful for piping,
// testing, and CLI/cron triggers) and logs DLQ events as JSON lines to stderr.
type stdinBroker struct {
	lines  chan []byte
	errCh  chan error
	topic  string
	dlqMu  sync.Mutex
	seq    uint64
	seqMu  sync.Mutex
	dlqOut io.Writer
}

func newStdinBroker(r io.Reader, topic string, dlqOut io.Writer) *stdinBroker {
	sc := bufio.NewScanner(r)
	// ScanLines needs space for the CRLF as well as a full 64 KiB event.
	sc.Buffer(make([]byte, 4096), 65536+2)
	b := &stdinBroker{
		lines:  make(chan []byte, 16),
		errCh:  make(chan error, 1),
		topic:  topic,
		dlqOut: dlqOut,
	}
	go func() {
		defer close(b.lines)
		for sc.Scan() {
			if len(sc.Bytes()) > 65536 {
				b.errCh <- fmt.Errorf("event exceeds 64 KiB")
				return
			}
			b.lines <- append([]byte(nil), sc.Bytes()...)
		}
		if err := sc.Err(); err != nil {
			b.errCh <- err
		}
	}()
	return b
}

func (b *stdinBroker) Receive(ctx context.Context) (connector.Message, error) {
	select {
	case <-ctx.Done():
		return connector.Message{}, ctx.Err()
	case line, ok := <-b.lines:
		if !ok {
			select {
			case err := <-b.errCh:
				return connector.Message{}, err
			default:
				return connector.Message{}, connector.ErrEndOfStream
			}
		}
		b.seqMu.Lock()
		b.seq++
		n := b.seq
		b.seqMu.Unlock()
		return connector.Message{
			ID:      fmt.Sprintf("%s-%d", b.topic, n),
			Topic:   b.topic,
			Payload: line,
		}, nil
	}
}

func (b *stdinBroker) Ack(context.Context, connector.Message) error        { return nil }
func (b *stdinBroker) Nack(context.Context, connector.Message, bool) error { return nil }
func (b *stdinBroker) PublishDLQ(_ context.Context, m connector.Message, reason string) error {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	return json.NewEncoder(b.dlqOut).Encode(map[string]any{
		"dlq":     true,
		"id":      m.ID,
		"topic":   m.Topic,
		"reason":  reason,
		"payload": string(m.Payload),
	})
}

// Permit a local development webhook without credentials. A network
// listener must authenticate publishers and protect the dead-letter queue.
func webhookTLS(listen, token, cert, key, ca string) (*tls.Config, error) {
	host, _, err := net.SplitHostPort(listen)
	if err != nil {
		return nil, err
	}
	if token == "" && !net.ParseIP(host).IsLoopback() {
		return nil, fmt.Errorf("non-loopback webhook requires WAS_BROKER_AUTH_TOKEN")
	}
	if token == "" && cert == "" && key == "" && ca == "" {
		return nil, nil
	}
	if cert == "" || key == "" {
		return nil, fmt.Errorf("set WAS_BROKER_TLS_CERT and WAS_BROKER_TLS_KEY for HTTPS")
	}
	return auth.ServerTLS(cert, key, ca)
}

func main() {
	log.SetFlags(0)
	app := &cli.App{Name: "was-connector", Usage: "Deliver events to a WAS function", Flags: []cli.Flag{
		&cli.StringFlag{Name: "broker", Value: "stdin", Usage: "broker adapter (stdin, http, redis, cron, kafka, rabbitmq, zmq, zenoh, bmq)"},
		&cli.StringFlag{Name: "topic", Value: "events", Usage: "topic, queue, or key expression"},
		&cli.StringFlag{Name: "event-source", Usage: "stable source name for a JSON event_id and payload envelope (bytes on Redis, Kafka, RabbitMQ or durable HTTP)"},
		&cli.StringFlag{Name: "group", Value: "was-group", Usage: "consumer group for kafka/redis"},
		&cli.IntFlag{Name: "partition", Value: 0, Usage: "partition index for -broker kafka"},
		&cli.BoolFlag{Name: "kafka-group", Usage: "let Kafka assign partitions, requires -group and -event-source"},
		&cli.StringFlag{Name: "amqp-user", Value: "guest", Usage: "username for -broker rabbitmq"},
		&cli.StringFlag{Name: "amqp-vhost", Value: "/", Usage: "vhost for -broker rabbitmq"},
		&cli.StringFlag{Name: "listen", Value: "", Usage: "listen IP:port for -broker http (e.g. 192.168.1.10:8090)"},
		&cli.StringFlag{Name: "broker-addr", Value: "", Usage: "broker address (host:port, rediss://host:port or amqps://host:port, RabbitMQ password via WAS_AMQP_PASS)"},
		&cli.StringFlag{Name: "schedule", Value: "@every 1s", Usage: "cron expression or '@every <dur>' for -broker cron"},
		&cli.StringFlag{Name: "payload", Value: "tick", Usage: "payload sent on each tick for -broker cron"},
		&cli.IntFlag{Name: "queue-size", Value: 1024, Usage: "bounded queue capacity for -broker http"},
		&cli.StringFlag{Name: "queue-dir", Usage: "persist HTTP deliveries and dead letters in a private local directory (absolute path, mode 0700)"},
		&cli.StringFlag{Name: "target", Value: "shm://a", Usage: "target worker or scheduler (shm://NAME or remote IP:port)"},
		&cli.StringFlag{Name: "function", Value: "", Usage: "target Wasm function name (required)"},
		&cli.StringFlag{Name: "abi", Value: "bytes", Usage: "guest ABI (bytes or i32)"},
		&cli.IntFlag{Name: "concurrency", Value: 1, Usage: "parallel consumer workers (Kafka and RabbitMQ require 1)"},
		&cli.IntFlag{Name: "retries", Value: 3, Usage: "max retries on proven non-delivery / 503 admission rejection"},
		&cli.DurationFlag{Name: "backoff", Value: 10 * time.Millisecond, Usage: "initial retry backoff"},
	}, Action: runConnector}
	if err := app.Run(os.Args); err != nil {
		log.Fatal(err)
	}
}

func runConnector(c *cli.Context) error {
	if c.Bool("kafka-group") && (c.String("broker") != "kafka" || !c.IsSet("group") || c.IsSet("partition")) {
		return fmt.Errorf("-kafka-group requires -broker kafka and -group, and excludes -partition")
	}
	if c.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", c.Args().First())
	}
	if c.IsSet("event-source") && c.String("event-source") == "" {
		return fmt.Errorf("-event-source requires a stable source name")
	}
	if c.IsSet("queue-dir") && (c.String("broker") != "http" || c.String("queue-dir") == "") {
		return fmt.Errorf("-queue-dir requires -broker http and a directory")
	}
	if c.Int("queue-size") < 1 || c.Int("queue-size") > 65536 || c.Int("concurrency") < 1 || c.Int("concurrency") > 256 || c.Int("retries") < 0 {
		return fmt.Errorf("expected queue-size 1..65536, concurrency 1..256 and nonnegative retries")
	}
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(sigCtx)
	defer cancel()

	delivery := connector.Config{
		Target:      c.String("target"),
		Function:    c.String("function"),
		EventSource: c.String("event-source"),
		ABI:         c.String("abi"),
		Concurrency: c.Int("concurrency"),
		MaxRetries:  c.Int("retries"),
		BaseBackoff: c.Duration("backoff"),
	}
	var d *connector.Dispatcher
	var broker connector.Broker
	var webhook http.Handler
	var webhookConfig *tls.Config
	var cleanup func()
	switch c.String("broker") {
	case "stdin":
		broker = newStdinBroker(os.Stdin, c.String("topic"), os.Stderr)
	case "http":
		if c.String("listen") == "" {
			return fmt.Errorf("-listen is required for -broker http")
		}
		token := os.Getenv("WAS_BROKER_AUTH_TOKEN")
		cfg, err := webhookTLS(c.String("listen"), token, os.Getenv("WAS_BROKER_TLS_CERT"), os.Getenv("WAS_BROKER_TLS_KEY"), os.Getenv("WAS_BROKER_TLS_CLIENT_CA"))
		if err != nil {
			return err
		}
		webhookConfig = cfg
		if c.IsSet("queue-dir") {
			queue, dispatcher, err := connector.OpenWebhookQueue(connector.WebhookOptions{
				Directory: c.String("queue-dir"), Topic: c.String("topic"), Capacity: c.Int("queue-size"),
				PublisherToken: token, AdminToken: os.Getenv("WAS_BROKER_ADMIN_TOKEN"),
			}, delivery)
			if err != nil {
				return err
			}
			defer queue.Close()
			d, webhook = dispatcher, queue.Handler()
		} else {
			httpBroker := connector.NewHTTPBroker(c.String("topic"), c.Int("queue-size"), token)
			broker, webhook = httpBroker, httpBroker.Handler()
		}
	case "redis":
		rb, err := connector.NewRedisGroupBroker(c.String("broker-addr"), c.String("topic"), c.String("group"))
		if err != nil {
			return err
		}
		cleanup = rb.Close
		broker = rb
	case "cron":
		cb, err := connector.NewCronBroker(c.String("schedule"), c.String("topic"), []byte(c.String("payload")), os.Stderr)
		if err != nil {
			return err
		}
		broker = cb
	case "kafka":
		if c.Int("partition") < 0 || c.Int("partition") > math.MaxInt32 {
			return fmt.Errorf("invalid kafka partition %d", c.Int("partition"))
		}
		var kb *connector.KafkaBroker
		var err error
		if c.Bool("kafka-group") {
			kb, err = connector.NewKafkaGroupBroker(c.String("broker-addr"), c.String("topic"), c.String("group"))
		} else {
			kb, err = connector.NewKafkaBroker(c.String("broker-addr"), c.String("topic"), c.String("group"), int32(c.Int("partition")))
		}
		if err != nil {
			return err
		}
		cleanup = kb.Close
		broker = kb
	case "rabbitmq", "amqp":
		pass := os.Getenv("WAS_AMQP_PASS")
		ab, err := connector.NewAMQPBroker(c.String("broker-addr"), c.String("topic"), c.String("amqp-user"), pass, c.String("amqp-vhost"))
		if err != nil {
			return err
		}
		cleanup = ab.Close
		broker = ab
	case "zmq":
		zb, err := connector.NewZMQBroker(c.String("broker-addr"), c.String("topic"), os.Stderr)
		if err != nil {
			return err
		}
		cleanup = zb.Close
		broker = zb
	case "zenoh":
		zb, err := connector.NewZenohBroker(c.String("broker-addr"), c.String("topic"), nil)
		if err != nil {
			return err
		}
		cleanup = zb.Close
		broker = zb
	case "bmq", "blazingmq":
		bb, err := connector.NewBMQBroker(c.String("broker-addr"), c.String("topic"))
		if err != nil {
			return err
		}
		cleanup = bb.Close
		broker = bb
	default:
		return fmt.Errorf("unsupported broker %q (supported: stdin, http, redis, cron, kafka, rabbitmq, zmq, zenoh, bmq)", c.String("broker"))
	}

	if cleanup != nil {
		defer cleanup()
	}
	if d == nil {
		var err error
		d, err = connector.NewDispatcher(broker, delivery)
		if err != nil {
			return err
		}
	}

	var shutDone chan struct{}
	srvErrCh := make(chan error, 1)
	if webhook != nil {
		ln, err := net.Listen("tcp", c.String("listen"))
		if err != nil {
			return err
		}
		ln = netutil.LimitListener(ln, 256)
		if webhookConfig != nil {
			ln = tls.NewListener(ln, webhookConfig)
		}
		srv := &http.Server{
			Handler:           webhook,
			MaxHeaderBytes:    16 << 10,
			ReadHeaderTimeout: 2 * time.Second,
			ReadTimeout:       5 * time.Second,
			WriteTimeout:      5 * time.Second,
			IdleTimeout:       30 * time.Second,
		}
		go func() {
			if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
				srvErrCh <- err
				cancel()
			}
		}()
		shutDone = make(chan struct{})
		go func() {
			defer close(shutDone)
			<-ctx.Done()
			shutCtx, shutCancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer shutCancel()
			if err := srv.Shutdown(shutCtx); err != nil {
				_ = srv.Close()
			}
		}()
		log.Printf("http broker listening on %s", ln.Addr())
	}
	runErr := d.Run(ctx)
	cancel()
	if shutDone != nil {
		<-shutDone
	}
	select {
	case err := <-srvErrCh:
		return err
	default:
	}
	if runErr != nil {
		return runErr
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]uint64{
		"processed": d.Stats.Processed.Load(),
		"acked":     d.Stats.Acked.Load(),
		"retried":   d.Stats.Retried.Load(),
		"dlqed":     d.Stats.DLQed.Load(),
	})
}
