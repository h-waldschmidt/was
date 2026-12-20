package connector

import (
	"encoding/base64"
	"strconv"
)

// Only durable sources with a replayable identity can opt into this contract.
// The source identifies the broker installation and topic lifetime. A change
// of address, consumer, delivery tag or group must leave the key unchanged.
type eventOrigin interface {
	eventID(source string, msg Message) string
}

type eventEnvelope struct {
	EventID string `json:"event_id"`
	Payload string `json:"payload"`
}

func field(s string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(s))
}

func (b *RedisBroker) eventID(source string, msg Message) string {
	return "v1:" + source + ":redis:" + field(msg.Topic) + ":" + msg.ID
}

func (q *WebhookQueue) eventID(source string, msg Message) string {
	return "v1:" + source + ":http:" + field(msg.Topic) + ":" + field(msg.producerID)
}

func (b *KafkaBroker) eventID(source string, msg Message) string {
	p := b.partition
	if msg.kafka != nil {
		p = msg.kafka.partition
	}
	return "v1:" + source + ":kafka:" + field(msg.Topic) + ":" + strconv.FormatInt(int64(p), 10) + ":" + msg.ID
}

func (b *AMQPBroker) eventID(source string, msg Message) string {
	if msg.producerID == "" {
		return ""
	}
	return "v1:" + source + ":amqp:" + field(b.vhost) + ":" + field(msg.Topic) + ":" + field(msg.producerID)
}
