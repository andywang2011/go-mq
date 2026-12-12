package rabbitmq

import (
	"context"
	"errors"

	amqp "github.com/rabbitmq/amqp091-go"
)

type publishChannel interface {
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
	// PublishWithConfirm publishes on a channel in confirm mode and returns the
	// pending broker confirmation for this message.
	PublishWithConfirm(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) (confirmWaiter, error)
	Confirm(noWait bool) error
	NotifyReturn(c chan amqp.Return) chan amqp.Return
	Close() error
}

// amqpPublishChannel adapts *amqp.Channel to publishChannel.
type amqpPublishChannel struct {
	*amqp.Channel
}

func (c amqpPublishChannel) PublishWithConfirm(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) (confirmWaiter, error) {
	dc, err := c.Channel.PublishWithDeferredConfirmWithContext(ctx, exchange, key, mandatory, immediate, msg)
	if err != nil {
		return nil, err
	}
	if dc == nil {
		return nil, errors.New("rabbitmq: channel is not in confirm mode")
	}
	return dc, nil
}

type consumeChannel interface {
	Qos(prefetchCount, prefetchSize int, global bool) error
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	Close() error
}

// confirmWaiter is the broker confirmation of one publish
// (*amqp.DeferredConfirmation in production).
type confirmWaiter interface {
	WaitContext(ctx context.Context) (bool, error)
}
