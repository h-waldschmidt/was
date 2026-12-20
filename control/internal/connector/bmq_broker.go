package connector

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const bmqMaxFrameBytes = 1 << 20

type bmqFrame struct {
	Op          string `json:"op"`
	Queue       string `json:"queue,omitempty"`
	GUID        string `json:"guid,omitempty"`
	Payload     string `json:"payload,omitempty"`
	Traceparent string `json:"traceparent,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Requeue     bool   `json:"requeue,omitempty"`
}

// BMQBroker is a zero-dependency BlazingMQ JSON-framed gateway adapter supporting
// queue open (OPEN), push consumption (PUSH), GUID confirmation (CONFIRM / Ack),
// negative ack with requeue (NACK), and dead-letter queue publishing (PUT to <queue>.dlq).
type BMQBroker struct {
	addr     string
	queue    string
	dlqQueue string
	dialer   net.Dialer

	conMu  sync.Mutex
	closed bool
	con    net.Conn
	rxMu   sync.Mutex
}

// NewBMQBroker creates a BlazingMQ queue consumer for addr (host:port) and queue URI.
func NewBMQBroker(addr, queue string) (*BMQBroker, error) {
	if addr == "" {
		return nil, errors.New("bmq broker address is required")
	}
	if queue == "" {
		queue = "bmq://was/events"
	}
	return &BMQBroker{
		addr:     addr,
		queue:    queue,
		dlqQueue: queue + ".dlq",
		dialer:   net.Dialer{Timeout: 2 * time.Second},
	}, nil
}

// Close closes the underlying BlazingMQ connection.
func (b *BMQBroker) Close() {
	b.conMu.Lock()
	b.closed = true
	if b.con != nil {
		_ = b.con.Close()
		b.con = nil
	}
	b.conMu.Unlock()
}

func writeBMQFrame(w io.Writer, f bmqFrame) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(data)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err = w.Write(data)
	return err
}

func readBMQFrame(r io.Reader) (bmqFrame, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return bmqFrame{}, err
	}
	sz := binary.BigEndian.Uint32(hdr[:])
	if sz == 0 || sz > bmqMaxFrameBytes {
		return bmqFrame{}, fmt.Errorf("invalid bmq frame size %d", sz)
	}
	buf := make([]byte, sz)
	if _, err := io.ReadFull(r, buf); err != nil {
		return bmqFrame{}, err
	}
	var f bmqFrame
	if err := json.Unmarshal(buf, &f); err != nil {
		return bmqFrame{}, err
	}
	return f, nil
}

func (b *BMQBroker) connectLocked(ctx context.Context) (net.Conn, error) {
	con, err := b.dialer.DialContext(ctx, "tcp", b.addr)
	if err != nil {
		return nil, err
	}
	_ = con.SetDeadline(time.Now().Add(3 * time.Second))
	if err := writeBMQFrame(con, bmqFrame{Op: "open", Queue: b.queue}); err != nil {
		_ = con.Close()
		return nil, err
	}
	ack, err := readBMQFrame(con)
	if err != nil || ack.Op != "open_ack" {
		_ = con.Close()
		return nil, errors.New("bmq open queue rejected")
	}
	return con, nil
}

func (b *BMQBroker) Receive(ctx context.Context) (Message, error) {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()

	for {
		if ctx.Err() != nil {
			return Message{}, ctx.Err()
		}
		b.conMu.Lock()
		if b.closed {
			b.conMu.Unlock()
			return Message{}, ErrEndOfStream
		}
		con := b.con
		if con == nil {
			var err error
			con, err = b.connectLocked(ctx)
			if err != nil {
				b.conMu.Unlock()
				if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
					return Message{}, err
				}
				continue
			}
			b.con = con
		}
		b.conMu.Unlock()

		_ = con.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		f, err := readBMQFrame(&frameReader{r: con})
		if err != nil {
			if errors.Is(err, errFrameIdle) {
				continue
			}
			b.conMu.Lock()
			if b.con == con {
				_ = con.Close()
				b.con = nil
			}
			b.conMu.Unlock()
			if err := waitBackoff(ctx, 200*time.Millisecond); err != nil {
				return Message{}, err
			}
			continue
		}
		if f.Op != "push" || f.GUID == "" {
			continue
		}
		return Message{
			ID:          f.GUID,
			Topic:       b.queue,
			Payload:     []byte(f.Payload),
			Traceparent: f.Traceparent,
		}, nil
	}
}

func (b *BMQBroker) sendOp(ctx context.Context, f bmqFrame) error {
	b.conMu.Lock()
	defer b.conMu.Unlock()
	if b.con == nil {
		return errors.New("bmq not connected")
	}
	deadline := time.Now().Add(3 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = b.con.SetWriteDeadline(deadline)
	if err := writeBMQFrame(b.con, f); err != nil {
		_ = b.con.Close()
		b.con = nil
		return err
	}
	return nil
}

func (b *BMQBroker) Ack(ctx context.Context, msg Message) error {
	return b.sendOp(ctx, bmqFrame{Op: "confirm", Queue: b.queue, GUID: msg.ID})
}

func (b *BMQBroker) Nack(ctx context.Context, msg Message, requeue bool) error {
	return b.sendOp(ctx, bmqFrame{Op: "nack", Queue: b.queue, GUID: msg.ID, Requeue: requeue})
}

func (b *BMQBroker) PublishDLQ(ctx context.Context, msg Message, reason string) error {
	return b.sendOp(ctx, bmqFrame{
		Op:      "put",
		Queue:   b.dlqQueue,
		GUID:    msg.ID,
		Reason:  reason,
		Payload: string(msg.Payload),
	})
}
