// Package mqadapter adapts the native RabbitMQ producer and consumer to the go-mq interfaces.
package mqadapter

import (
	"context"
	"fmt"
	"strconv"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitConsumer is the subset of rabbitmq.Consumer used by the adapter.
type rabbitConsumer interface {
	Consume(ctx context.Context, queue string, handler rabbitmq.MessageHandler) error
	Close() error
}

// Consumer adapts rabbitmq.Consumer to mq.Consumer.
// Run wraps the handler with mq.Recover and calls Consume (topic = queue name).
type Consumer struct {
	inner rabbitConsumer
}

// NewConsumer wraps a rabbitmq.Consumer as mq.Consumer.
// It returns nil when c is nil.
func NewConsumer(c rabbitmq.Consumer) *Consumer {
	if c == nil {
		return nil
	}
	return &Consumer{inner: c}
}

// Run consumes from topic (queue) and invokes the recover-wrapped handler.
func (c *Consumer) Run(ctx context.Context, topic string, h mq.Handler) error {
	if c == nil || c.inner == nil {
		return fmt.Errorf("rabbitmq mqadapter: consumer is nil")
	}
	if h == nil {
		return ErrNilHandler
	}
	h = mq.Chain(h, mq.Recover)
	return c.inner.Consume(ctx, topic, func(ctx context.Context, d amqp.Delivery) error {
		return h(ctx, fromDelivery(topic, d))
	})
}

// Close closes the underlying RabbitMQ consumer.
func (c *Consumer) Close() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.Close()
}

func fromDelivery(topic string, d amqp.Delivery) mq.Message {
	out := mq.Message{
		Topic: topic,
		Key:   d.MessageId,
		Body:  d.Body,
		Delivery: mq.Delivery{
			ID:      d.MessageId,
			Attempt: rabbitmq.DeliveryAttempt(d),
		},
	}
	if len(d.Headers) > 0 {
		out.Headers = make(mq.Header, len(d.Headers))
		for k, v := range d.Headers {
			if s, ok := v.(string); ok {
				out.Headers[k] = s
			} else if b, ok := v.([]byte); ok {
				out.Headers[k] = string(b)
			}
		}
		out.SchemaVersion, _ = strconv.Atoi(out.Headers[mq.HeaderSchemaVersion])
	}
	return out
}

var _ mq.Consumer = (*Consumer)(nil)
