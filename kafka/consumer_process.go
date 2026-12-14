package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

// processMessage handles msg with retries. It returns a non-nil error only when
// the message failed and could not be dead-lettered (the DLQ publish failed); the
// offset is then NOT marked, so the message is redelivered after the claim ends.
func (c *Consumer) processMessage(ctx context.Context, sess sarama.ConsumerGroupSession, msg *sarama.ConsumerMessage) error {
	return c.processMessageMark(ctx, func() { sess.MarkMessage(msg, "") }, msg)
}

// processMessageMark is processMessage with the offset marking supplied by the
// caller (ConsumeClaim passes the in-order offset tracker).
//
// A message that fails MaxRetries+1 attempts goes to the DLQ, is dropped when
// DropPoisonWithoutDLQ is set, and otherwise is retried in place, round after
// round, until the handler succeeds or ctx ends. It is not committed meanwhile.
// Ending the claim instead would make Sarama cancel the whole session, so one
// poison message would rebalance every partition of the group.
func (c *Consumer) processMessageMark(ctx context.Context, mark func(), msg *sarama.ConsumerMessage) error {
	poisoned := false
	for {
		lastErr, done := c.attempt(ctx, msg)
		if done {
			if lastErr == nil && ctx.Err() == nil {
				mark()
			}
			return nil
		}
		// All attempts failed.
		if !poisoned {
			poisoned = true
			if c.config.Hooks.OnPoison != nil {
				c.config.Hooks.OnPoison(ctx, msg, lastErr)
			} else {
				// Never silent. The handler error is left out: it may hold payload data.
				slog.WarnContext(ctx, "kafka: message failed all attempts",
					"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset)
			}
		}
		if c.dlqProducer != nil && c.config.DLQTopic != "" {
			if dlqErr := sendDLQ(ctx, c.dlqProducer, c.config.DLQTopic, msg, lastErr); dlqErr != nil {
				if c.config.Hooks.OnDLQFailed != nil {
					c.config.Hooks.OnDLQFailed(ctx, msg, dlqErr)
				}
				return fmt.Errorf("kafka: dlq send failed for %s/%d@%d, offset not committed: %w",
					msg.Topic, msg.Partition, msg.Offset, dlqErr)
			}
			mark()
			return nil
		}
		if c.config.DropPoisonWithoutDLQ {
			mark()
			return nil
		}
		// No DLQ and no opt-in to drop: keep the offset, pause, try again.
		if sleepCtx(ctx, jitter(c.config.ConsumeRetryDelay)) != nil {
			return nil //nolint:nilerr // ctx ended: leave the message uncommitted for redelivery
		}
	}
}

// attempt runs the handler up to MaxRetries+1 times. done is true when the
// message was handled (lastErr nil) or ctx ended, which leaves it uncommitted
// for redelivery instead of treating a failure caused by the stop as poison.
func (c *Consumer) attempt(ctx context.Context, msg *sarama.ConsumerMessage) (lastErr error, done bool) {
	for retries := 0; ; {
		if ctx.Err() != nil {
			return nil, true
		}
		err := c.handler.HandleMessage(ctx, msg)
		if err == nil {
			return nil, true
		}
		lastErr = err
		if c.config.Hooks.OnHandlerError != nil {
			c.config.Hooks.OnHandlerError(ctx, msg, err, retries+1)
		}
		if ctx.Err() != nil {
			return nil, true
		}
		retries++
		if retries > c.config.MaxRetries {
			return lastErr, false
		}
		if sleepCtx(ctx, jitter(c.config.RetryDelay)) != nil {
			return nil, true
		}
	}
}
