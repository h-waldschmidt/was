//go:build !zmq

package connector

import (
	"errors"
	"io"
)

func NewZMQBroker(string, string, io.Writer) (interface {
	Broker
	Close()
}, error) {
	return nil, errors.New("ZeroMQ needs libzmq and a build with -tags zmq (included in Docker)")
}
