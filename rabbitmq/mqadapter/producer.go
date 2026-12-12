package mqadapter

import (
	"context"
	"fmt"
	"strconv"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitPublisher is the subset of rabbitmq.Producer used by the adapter.
type rabbitPublisher interface {
	Publish(ctx context.Context, exchange, routingKey string, body []byte, opts ...rabbitmq.PublishOption) error
	Close() error
}

// Producer adapts rabbitmq.Producer to mq.Producer.
// Message.Topic is used as the routing key; exchange is fixed at construction.
type Producer struct {
	inner    rabbitPublisher
	exchange string
}

// NewProducer wraps a rabbitmq.Producer as mq.Producer.
// It returns nil when p is nil.
func NewProducer(p rabbitmq.Producer, exchange string) *Producer {
	if p == nil {
		return nil
	}
	return &Producer{inner: p, exchange: exchange}
}

// Publish sends msg via the underlying rabbitmq.Producer.
func (p *Producer) Publish(ctx context.Context, msg mq.Message) error {
	if p == nil || p.inner == nil {
		return fmt.Errorf("rabbitmq mqadapter: producer is nil")
	}
	var opts []rabbitmq.PublishOption
	if msg.Key != "" {
		key := msg.Key
		opts = append(opts, func(m *amqp.Publishing) {
			m.MessageId = key
		})
	}
	if len(msg.Headers) > 0 || msg.SchemaVersion != 0 {
		headers := amqp.Table{}
		for k, v := range msg.Headers {
			headers[k] = v
		}
		if msg.SchemaVersion != 0 {
			headers[mq.HeaderSchemaVersion] = strconv.Itoa(msg.SchemaVersion)
		}
		opts = append(opts, func(m *amqp.Publishing) {
			m.Headers = headers
		})
	}
	return p.inner.Publish(ctx, p.exchange, msg.Topic, msg.Body, opts...)
}

// Close closes the underlying RabbitMQ producer.
func (p *Producer) Close() error {
	if p == nil || p.inner == nil {
		return nil
	}
	return p.inner.Close()
}

var _ mq.Producer = (*Producer)(nil)
