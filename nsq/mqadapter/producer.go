package mqadapter

import (
	"context"
	"fmt"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/nsq"
)

// Producer adapts nsq.Producer to mq.Producer (Publish → Publish).
type Producer struct {
	inner nsq.Producer
}

// NewProducer wraps an nsq.Producer as mq.Producer.
// It returns nil when p is nil.
func NewProducer(p nsq.Producer) *Producer {
	if p == nil {
		return nil
	}
	return &Producer{inner: p}
}

// Publish sends msg.Body to msg.Topic, giving up when ctx ends.
//
// NSQ messages are a bare body, so Message.Key, Message.Headers and
// Message.SchemaVersion cannot be carried. Instead of dropping them silently,
// Publish returns ErrUnsupported when any is set. Encode idempotency keys, locale
// and versions in Body, or use the native go-nsq API.
func (p *Producer) Publish(ctx context.Context, msg mq.Message) error {
	if p == nil || p.inner == nil {
		return fmt.Errorf("nsq mqadapter: producer is nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if msg.Key != "" {
		return fmt.Errorf("%w: Key", ErrUnsupported)
	}
	if len(msg.Headers) > 0 {
		return fmt.Errorf("%w: Headers", ErrUnsupported)
	}
	if msg.SchemaVersion != 0 {
		return fmt.Errorf("%w: SchemaVersion", ErrUnsupported)
	}
	return nsq.PublishContext(ctx, p.inner, msg.Topic, msg.Body)
}

// Close stops the underlying NSQ producer.
func (p *Producer) Close() error {
	if p == nil || p.inner == nil {
		return nil
	}
	p.inner.Stop()
	return nil
}

var _ mq.Producer = (*Producer)(nil)
