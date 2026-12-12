package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

// processMessage handles msg with retries. It returns a non-nil error when the
// message failed and could not be dead-lettered (publish failed, or no DLQ and
// DropPoisonWithoutDLQ unset); the offset is then NOT marked, so the message is
// redelivered after the claim ends.
func (c *Consumer) processMessage(ctx context.Context, sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	return c.processMessageMark(ctx, func() { sess.MarkMessage(msg, "") }, msg)
}

// processMessageMark is processMessage with the offset marking supplied by the
// caller (ConsumeClaim passes the in-order offset tracker).
func (c *Consumer) processMessageMark(ctx context.Context, mark func(), msg *sarama.ConsumerMessage) error {
	retries := 0
	var lastErr error
	for {
		if ctx.Err() != nil {
			return nil //nolint:nilerr // the claim is ending: leave the message uncommitted for redelivery
		}
		err := c.handler.HandleMessage(ctx, msg)
		if err == nil {
			mark()
			return nil
		}
		lastErr = err
		if c.config.Hooks.OnHandlerError != nil {
			c.config.Hooks.OnHandlerError(ctx, msg, err, retries+1)
		}
		if ctx.Err() != nil {
			// The claim is ending, which may be why the handler failed: leave the
			// message uncommitted instead of treating it as poison.
			return nil //nolint:nilerr // intentional, see the comment above
		}
		retries++
		if retries > c.config.MaxRetries {
			if c.config.Hooks.OnPoison != nil {
				c.config.Hooks.OnPoison(ctx, msg, lastErr)
			} else {
				// Never silent. The handler error is left out: it may hold payload data.
				slog.WarnContext(ctx, "kafka: message failed all attempts",
					"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
			}
			if c.dlqProducer != nil && c.config.DLQTopic != "" {
				if dlqErr := sendDLQ(ctx, c.dlqProducer, c.config.DLQTopic, msg, lastErr); dlqErr != nil {
					if c.config.Hooks.OnDLQFailed != nil {
						c.config.Hooks.OnDLQFailed(ctx, msg, dlqErr)
					}
					return fmt.Errorf("kafka: dlq send failed for %s/%d@%d, offset not committed: %w",
						msg.Topic, msg.Partition, msg.Offset, dlqErr)
				}
			} else if !c.config.DropPoisonWithoutDLQ {
				// Pause so that redelivery does not spin the group.
				_ = sleepCtx(ctx, jitter(c.config.ConsumeRetryDelay))
				return fmt.Errorf("%w: %s/%d@%d: %w",
					ErrPoisonMessage, msg.Topic, msg.Partition, msg.Offset, lastErr)
			}
			mark()
			return nil
		}
		if sleepCtx(ctx, jitter(c.config.RetryDelay)) != nil {
			return nil //nolint:nilerr // ctx ended while waiting: leave the message uncommitted
		}
	}
}
