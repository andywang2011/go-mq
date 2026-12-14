// Package mqadapter adapts the native Kafka producer and consumer to the go-mq interfaces.
package mqadapter

import (
	"context"
	"fmt"
	"strconv"
	"sync"

	"github.com/IBM/sarama"
	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/kafka"
)

// GroupFactory builds a kafka.GroupConsumer for one Run invocation.
// topic is the mq.Consumer.Run topic; implementations typically set
// ConsumerConfig.Topics to []string{topic}.
type GroupFactory func(ctx context.Context, topic string, handler kafka.ConsumerHandler) (kafka.GroupConsumer, error)

// Consumer adapts a Kafka group factory to mq.Consumer.
// Run creates a GroupConsumer, then calls Start.
type Consumer struct {
	factory GroupFactory

	mu      sync.Mutex
	current kafka.GroupConsumer
}

// NewConsumer returns an mq.Consumer that creates a Kafka group on each Run.
// It returns nil when factory is nil.
func NewConsumer(factory GroupFactory) *Consumer {
	if factory == nil {
		return nil
	}
	return &Consumer{factory: factory}
}

// Run builds a GroupConsumer for topic with a recover-wrapped handler, then Start.
func (c *Consumer) Run(ctx context.Context, topic string, h mq.Handler) error {
	if c == nil || c.factory == nil {
		return fmt.Errorf("kafka mqadapter: consumer factory is nil")
	}
	if h == nil {
		return ErrNilHandler
	}
	h = mq.Chain(h, mq.Recover)
	gc, err := c.factory(ctx, topic, &bridgeHandler{h: h})
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.current = gc
	c.mu.Unlock()
	return gc.Start(ctx)
}

// Close closes the GroupConsumer created by the last Run, if any.
func (c *Consumer) Close() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	gc := c.current
	c.current = nil
	c.mu.Unlock()
	if gc == nil {
		return nil
	}
	return gc.Close()
}

type bridgeHandler struct {
	h mq.Handler
}

func (b *bridgeHandler) HandleMessage(ctx context.Context, msg *sarama.ConsumerMessage) error {
	if b == nil || b.h == nil {
		return ErrNilHandler
	}
	return b.h(ctx, fromSarama(msg))
}

func fromSarama(msg *sarama.ConsumerMessage) mq.Message {
	if msg == nil {
		return mq.Message{}
	}
	out := mq.Message{
		Topic:    msg.Topic,
		Body:     msg.Value,
		Delivery: mq.Delivery{ID: fmt.Sprintf("%s/%d/%d", msg.Topic, msg.Partition, msg.Offset)},
	}
	if len(msg.Key) > 0 {
		out.Key = string(msg.Key)
	}
	if len(msg.Headers) > 0 {
		out.Headers = make(mq.Header, len(msg.Headers))
		for _, h := range msg.Headers {
			if h == nil {
				continue
			}
			out.Headers[string(h.Key)] = string(h.Value)
		}
		out.SchemaVersion, _ = strconv.Atoi(out.Headers[mq.HeaderSchemaVersion])
	}
	return out
}

var _ mq.Consumer = (*Consumer)(nil)
