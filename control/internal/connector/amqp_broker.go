package connector

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The dispatcher serializes delivery and settlement on one channel.
type AMQPBroker struct {
	addr, queue, user, pass, vhost string
	secure                         bool
	mu                             sync.Mutex
	closed                         bool
	gen                            uint64
	session                        *amqpSession
}

type amqpSession struct {
	raw        net.Conn
	conn       *amqp.Connection
	ch         *amqp.Channel
	deliveries <-chan amqp.Delivery
	confirms   <-chan amqp.Confirmation
	returns    <-chan amqp.Return
}

// NewAMQPBroker creates an AMQP 0-9-1 (RabbitMQ) consumer adapter.
func NewAMQPBroker(addr, queue, user, pass, vhost string) (*AMQPBroker, error) {
	if addr == "" {
		return nil, errors.New("amqp broker address is required")
	}
	if queue == "" {
		queue = "events"
	}
	if user == "" {
		user = "guest"
	}
	if pass == "" {
		pass = "guest"
	}
	if vhost == "" {
		vhost = "/"
	}
	if len(queue) > 251 {
		return nil, errors.New("amqp queue name exceeds 251 bytes")
	}
	if len(vhost) > 255 {
		return nil, errors.New("amqp vhost exceeds 255 bytes")
	}
	address, secure := strings.CutPrefix(addr, "amqps://")
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	if !secure && !net.ParseIP(host).IsLoopback() {
		return nil, errors.New("remote RabbitMQ requires amqps://host:port")
	}
	return &AMQPBroker{addr: address, queue: queue, user: user, pass: pass, vhost: vhost, secure: secure}, nil
}

func parseAMQPMsgID(id string) (uint64, uint64, error) {
	gStr, tStr, ok := strings.Cut(id, ":")
	if !ok {
		return 0, 0, fmt.Errorf("invalid amqp delivery id %q", id)
	}
	gen, err1 := strconv.ParseUint(gStr, 10, 64)
	tag, err2 := strconv.ParseUint(tStr, 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, fmt.Errorf("invalid amqp delivery id %q", id)
	}
	return gen, tag, nil
}

func (b *AMQPBroker) Close() {
	b.mu.Lock()
	b.closed = true
	s := b.session
	b.session = nil
	b.mu.Unlock()
	if s != nil {
		_ = s.conn.CloseDeadline(time.Now().Add(time.Second))
	}
}

func (b *AMQPBroker) connect(ctx context.Context) (*amqpSession, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var dialer net.Dialer
	var raw net.Conn
	var err error
	if b.secure {
		d := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS13}}
		raw, err = d.DialContext(ctx, "tcp", b.addr)
	} else {
		raw, err = dialer.DialContext(ctx, "tcp", b.addr)
	}
	if err != nil {
		return nil, err
	}
	// Cancel a stalled handshake, including channel and consumer setup.
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer stop()
	conn, err := amqp.Open(raw, amqp.Config{
		SASL:  []amqp.Authentication{&amqp.PlainAuth{Username: b.user, Password: b.pass}},
		Vhost: b.vhost, Heartbeat: 10 * time.Second, FrameSize: 131072, Locale: "en_US",
	})
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	s := &amqpSession{raw: raw, conn: conn}
	if s.ch, err = conn.Channel(); err == nil {
		err = s.ch.Qos(1, 0, false)
	}
	if err == nil {
		err = s.ch.Confirm(false)
	}
	if err == nil {
		s.returns = s.ch.NotifyReturn(make(chan amqp.Return, 1))
		s.confirms = s.ch.NotifyPublish(make(chan amqp.Confirmation, 1))
		s.deliveries, err = s.ch.Consume(b.queue, "ctag", false, false, false, false, nil)
	}
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	if !stop() {
		_ = raw.Close()
		return nil, ctx.Err()
	}
	return s, nil
}

func (b *AMQPBroker) Receive(ctx context.Context) (Message, error) {
	for {
		b.mu.Lock()
		s, gen, closed := b.session, b.gen, b.closed
		b.mu.Unlock()
		if closed {
			return Message{}, ErrEndOfStream
		}
		if s == nil {
			var err error
			s, err = b.connect(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return Message{}, ctx.Err()
				}
				var netErr net.Error
				if !errors.As(err, &netErr) {
					return Message{}, err
				}
				if err = waitBackoff(ctx, 200*time.Millisecond); err != nil {
					return Message{}, err
				}
				continue
			}
			b.mu.Lock()
			if b.closed {
				b.mu.Unlock()
				_ = s.raw.Close()
				return Message{}, ErrEndOfStream
			}
			b.gen++
			b.session, gen = s, b.gen
			b.mu.Unlock()
		}
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case delivery, ok := <-s.deliveries:
			if !ok {
				b.mu.Lock()
				if b.session == s {
					b.session = nil
				}
				b.mu.Unlock()
				_ = s.raw.Close()
				if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
					return Message{}, err
				}
				continue
			}
			return Message{ID: fmt.Sprintf("%d:%d", gen, delivery.DeliveryTag), producerID: delivery.MessageId,
				Topic: b.queue, Payload: delivery.Body}, nil
		}
	}
}

func (b *AMQPBroker) delivery(id string) (*amqpSession, uint64, error) {
	gen, tag, err := parseAMQPMsgID(id)
	if err != nil {
		return nil, 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.session == nil || b.gen != gen || tag == 0 {
		return nil, 0, errors.New("stale AMQP delivery")
	}
	return b.session, tag, nil
}

func (b *AMQPBroker) Ack(ctx context.Context, msg Message) error {
	return b.settle(ctx, msg, false)
}

func (b *AMQPBroker) Nack(ctx context.Context, msg Message, requeue bool) error {
	return b.settle(ctx, msg, requeue)
}

func (b *AMQPBroker) settle(ctx context.Context, msg Message, requeue bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s, tag, err := b.delivery(msg.ID)
	if err != nil {
		return err
	}
	_ = s.raw.SetWriteDeadline(time.Now().Add(3 * time.Second))
	defer s.raw.SetWriteDeadline(time.Time{})
	if requeue {
		return s.ch.Nack(tag, false, true)
	}
	// Explicit, confirmed DLQ publication already handled the failed message.
	return s.ch.Ack(tag, false)
}

func (b *AMQPBroker) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	s, _, err := b.delivery(msg.ID)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	_ = s.raw.SetWriteDeadline(deadline)
	defer s.raw.SetWriteDeadline(time.Time{})
	tag := s.ch.GetNextPublishSeqNo()
	headers := amqp.Table{"was-error": reason[:min(len(reason), 1024)]}
	if msg.EventID != "" {
		headers["was-event-id"] = msg.EventID
	}
	err = s.ch.PublishWithContext(ctx, "", b.queue+".dlq", true, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, Body: msg.Payload, Headers: headers, MessageId: msg.producerID,
	})
	if err == nil {
		err = confirmDelivery(ctx, tag, s.confirms, s.returns)
	}
	if err != nil {
		_ = s.raw.Close()
	} // Unsettled original returns to the broker.
	return err
}

func confirmDelivery(ctx context.Context, tag uint64, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c, ok := <-confirms:
		if !ok || !c.Ack || c.DeliveryTag != tag {
			return errors.New("unconfirmed AMQP dead letter")
		}
	}
	// RabbitMQ sends Basic.Return before Basic.Ack for unroutable mandatory
	// publishes. Both may already be buffered when the consumer wakes.
	select {
	case ret, ok := <-returns:
		if !ok {
			return amqp.ErrClosed
		}
		return fmt.Errorf("unroutable AMQP dead letter: %s", ret.ReplyText)
	default:
		return nil
	}
}
