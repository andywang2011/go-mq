// Package mqadapter adapts the native NSQ producer and consumer to the go-mq interfaces.
package mqadapter

import (
	"context"
	"fmt"
	"sync"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/nsq"
	nsqio "github.com/nsqio/go-nsq"
)

// ConsumerFactory builds an nsq.Consumer for one Run invocation.
type ConsumerFactory func(ctx context.Context, topic string, handler nsqio.Handler) (nsq.Consumer, error)

// Consumer adapts an NSQ consumer factory to mq.Consumer.
// Run creates a consumer with a recover-wrapped handler, then blocks until
// ctx is done (Stop) or the consumer StopChan fires.
type Consumer struct {
	factory ConsumerFactory

	mu      sync.Mutex
	current nsq.Consumer
}

// NewConsumer returns an mq.Consumer that creates an NSQ consumer on each Run.
// It returns nil when factory is nil.
func NewConsumer(factory ConsumerFactory) *Consumer {
	if factory == nil {
		return nil
	}
	return &Consumer{factory: factory}
}

// Run builds a consumer for topic, then waits until ctx cancellation or stop.
//
// The mq.Message passed to h has Topic, Body and Delivery populated; NSQ has
// no Key or Headers, so those fields are always empty on this adapter.
func (c *Consumer) Run(ctx context.Context, topic string, h mq.Handler) error {
	if c == nil || c.factory == nil {
		return fmt.Errorf("nsq mqadapter: consumer factory is nil")
	}
	if h == nil {
		return ErrNilHandler
	}
	h = mq.Chain(h, mq.Recover)
	cons, err := c.factory(ctx, topic, nsqio.HandlerFunc(func(m *nsqio.Message) error {
		if m == nil {
			return nil
		}
		return h(ctx, mq.Message{
			Topic:    topic,
			Body:     m.Body,
			Delivery: mq.Delivery{ID: string(m.ID[:]), Attempt: int(m.Attempts)},
		})
	}))
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.current = cons
	c.mu.Unlock()

	select {
	case <-ctx.Done():
		cons.Stop()
		<-cons.StopChan()
		return ctx.Err()
	case <-cons.StopChan():
		return nil
	}
}

// Close stops the consumer created by the last Run, if any.
func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	cons := c.current
	c.current = nil
	c.mu.Unlock()
	if cons == nil {
		return nil
	}
	cons.Stop()
	<-cons.StopChan()
	return nil
}

var _ mq.Consumer = (*Consumer)(nil)
