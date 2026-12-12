package nsq

import (
	"context"
	"fmt"
	"time"
)

// publishWithContext waits for publish or for ctx, whichever ends first. A
// publish already handed to the driver cannot be recalled: after a context error
// the message may still arrive.
func publishWithContext(ctx context.Context, p Producer, publish func() error) error {
	if p == nil {
		return fmt.Errorf("nsq: producer is nil")
	}
	ctx = ctxOrBackground(ctx)
	if err := ctx.Err(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- publish() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// PublishContext is p.Publish bounded by ctx.
func PublishContext(ctx context.Context, p Producer, topic string, body []byte) error {
	return publishWithContext(ctx, p, func() error { return p.Publish(topic, body) })
}

// MultiPublishContext is p.MultiPublish bounded by ctx.
func MultiPublishContext(ctx context.Context, p Producer, topic string, bodies [][]byte) error {
	return publishWithContext(ctx, p, func() error { return p.MultiPublish(topic, bodies) })
}

// DeferredPublishContext is p.DeferredPublish bounded by ctx.
func DeferredPublishContext(ctx context.Context, p Producer, topic string, delay time.Duration, body []byte) error {
	return publishWithContext(ctx, p, func() error { return p.DeferredPublish(topic, delay, body) })
}

// PublishContext is Publish bounded by ctx.
func (c *Client) PublishContext(ctx context.Context, topic string, body []byte) error {
	if c == nil {
		return fmt.Errorf("nsq: producer is nil")
	}
	return PublishContext(ctx, c.producer, topic, body)
}
