package main

import (
	"context"
	"io"
	"strings"
	"testing"

	"was/control/internal/connector"
)

func TestStdinPayloadBoundary(t *testing.T) {
	for _, ending := range []string{"", "\n", "\r\n"} {
		line := strings.Repeat("x", 65536)
		broker := newStdinBroker(strings.NewReader(line+ending), "test", io.Discard)
		msg, err := broker.Receive(context.Background())
		if err != nil || string(msg.Payload) != line {
			t.Fatalf("full-size event with ending %q: length %d, error %v", ending, len(msg.Payload), err)
		}
		if _, err := broker.Receive(context.Background()); err != connector.ErrEndOfStream {
			t.Fatalf("expected clean end of stdin, got %v", err)
		}
		broker = newStdinBroker(strings.NewReader(line+"x"+ending), "test", io.Discard)
		if _, err := broker.Receive(context.Background()); err == nil || err == connector.ErrEndOfStream {
			t.Fatalf("oversized event with ending %q: error %v", ending, err)
		}
	}
}

func TestWebhookTransportPolicy(t *testing.T) {
	for _, tc := range []struct {
		listen, token string
		allowed       bool
	}{
		{"127.0.0.1:8080", "", true},
		{"[::1]:8080", "", true},
		{":8080", "", false},
		{"192.0.2.1:8080", "", false},
		{"127.0.0.1:8080", "secret", false},
		{"192.0.2.1:8080", "secret", false},
	} {
		if _, err := webhookTLS(tc.listen, tc.token, "", "", ""); (err == nil) != tc.allowed {
			t.Errorf("%s: %v", tc.listen, err)
		}
	}
}
