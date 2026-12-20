//go:build zmq

package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/pebbe/zmq4"
)

type ZMQBroker struct {
	topic       string
	socket      *zmq4.Socket
	rxMu, dlqMu sync.Mutex
	closed      atomic.Bool
	dlqOut      io.Writer
	seq         atomic.Uint64
}

func NewZMQBroker(addr, topic string, dlqOut io.Writer) (*ZMQBroker, error) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return nil, err
	}
	if topic == "" {
		topic = "zmq"
	}
	if dlqOut == nil {
		dlqOut = io.Discard
	}
	s, err := zmq4.NewSocket(zmq4.PULL)
	if err != nil {
		return nil, err
	}
	if err = s.SetLinger(0); err == nil {
		err = s.SetMaxmsgsize(1 << 20)
	}
	if err == nil {
		err = s.SetRcvhwm(32)
	}
	if err == nil {
		err = s.SetRcvtimeo(100 * time.Millisecond)
	}
	if err == nil {
		err = s.Connect("tcp://" + addr)
	}
	if err != nil {
		s.Close()
		return nil, err
	}
	return &ZMQBroker{topic: topic, socket: s, dlqOut: dlqOut}, nil
}

func (b *ZMQBroker) Close() {
	if b.closed.Swap(true) {
		return
	}
	b.rxMu.Lock()
	defer b.rxMu.Unlock()
	_ = b.socket.Close()
}

func (b *ZMQBroker) Receive(ctx context.Context) (Message, error) {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()
	for parts := 0; !b.closed.Load(); {
		if ctx.Err() != nil {
			return Message{}, ctx.Err()
		}
		body, err := b.socket.RecvBytes(0)
		if zmq4.AsErrno(err) == zmq4.Errno(syscall.EAGAIN) {
			continue
		}
		if err != nil {
			return Message{}, err
		}
		parts++
		if parts > 64 {
			return Message{}, errors.New("too many ZeroMQ frames")
		}
		more, err := b.socket.GetRcvmore()
		if err != nil {
			return Message{}, err
		}
		if !more {
			return Message{ID: fmt.Sprintf("%s-%d", b.topic, b.seq.Add(1)), Topic: b.topic, Payload: body}, nil
		}
	}
	return Message{}, ErrEndOfStream
}

func (b *ZMQBroker) Ack(context.Context, Message) error        { return nil }
func (b *ZMQBroker) Nack(context.Context, Message, bool) error { return nil }

func (b *ZMQBroker) PublishDLQ(_ context.Context, msg Message, reason string) error {
	b.dlqMu.Lock()
	defer b.dlqMu.Unlock()
	return json.NewEncoder(b.dlqOut).Encode(DLQEntry{
		ID:      msg.ID,
		Topic:   msg.Topic,
		Reason:  reason,
		Payload: string(msg.Payload),
	})
}
