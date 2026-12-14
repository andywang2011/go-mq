package rabbitmq

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"

	amqp "github.com/rabbitmq/amqp091-go"
)

// MessageHandler is invoked per delivery; return nil to ack.
type MessageHandler func(ctx context.Context, msg amqp.Delivery) error

type consumer struct {
	conn    *Conn
	channel consumeChannel
	cfg     Config
	closed  atomic.Bool // set by Close
}

var _ Consumer = (*consumer)(nil)

var newConnForConsumer = NewConn

func newConsumerFromConn(ctx context.Context, cfg Config, connect func(context.Context, Config) (*Conn, error)) (Consumer, error) {
	cfg, err := prepareConfig(cfg)
	if err != nil {
		return nil, err
	}
	conn, err := connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	ch, err := openConsumeChannel(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}
	return &consumer{conn: conn, channel: ch, cfg: cfg}, nil
}

// NewConsumer creates a consumer (returns mock-friendly Consumer interface).
// The config is validated before connecting; ctx bounds the connect.
func NewConsumer(ctx context.Context, cfg Config) (Consumer, error) {
	cfg, err := prepareConfig(cfg)
	if err != nil {
		return nil, err
	}
	return newConsumerFromConn(ctxOrBackground(ctx), cfg, newConnForConsumer)
}

// NewConsumerWithRetry creates a consumer with exponential-backoff startup retry.
// Retries stop as soon as ctx is cancelled.
func NewConsumerWithRetry(ctx context.Context, cfg Config) (Consumer, error) {
	ctx = ctxOrBackground(ctx)
	cfg, err := prepareConfig(cfg)
	if err != nil {
		return nil, err
	}
	retry := cfg.Retry
	if retry.MaxAttempts <= 0 {
		retry = DefaultRetryConfig()
	}
	normalizeRetry(&retry)
	cfg.Retry = retry
	rm := newRetryManager(retry)
	var consumer Consumer
	var lastErr error
	err = rm.execute(ctx, func(ctx context.Context) error {
		c, err := NewConsumer(ctx, cfg)
		if err != nil {
			lastErr = err
			return err
		}
		consumer = c
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("rabbitmq consumer retry failed after %d attempts: %w", retry.MaxAttempts, lastErr)
	}
	return consumer, nil
}

// shouldRequeue reports whether a failed delivery may be requeued. False makes
// the broker dead-letter (or, without a dead-letter exchange, discard) it.
func (c *consumer) shouldRequeue(d amqp.Delivery) bool {
	if c.cfg.UnlimitedRedelivery {
		return true
	}
	count, counted := headerDeliveryCount(d)
	if !counted {
		// No count (classic queue): one redelivery is all that can be bounded.
		return !d.Redelivered
	}
	limit := c.cfg.MaxRedelivery
	if limit <= 0 {
		limit = defaultMaxRedelivery
	}
	return count < limit
}

// deliveryCount returns how many times d was already delivered before this
// attempt. Quorum queues expose the exact value in x-delivery-count; otherwise
// the redelivered flag yields a count of one.
func deliveryCount(d amqp.Delivery) int {
	if v, ok := headerDeliveryCount(d); ok {
		return v
	}
	if d.Redelivered {
		return 1
	}
	return 0
}

// DeliveryAttempt returns the 1-based delivery attempt of d: exact on quorum
// queues (x-delivery-count), 2 for a redelivered message on a classic queue,
// otherwise 1.
func DeliveryAttempt(d amqp.Delivery) int {
	return deliveryCount(d) + 1
}

// headerDeliveryCount reads x-delivery-count; ok is false when it is absent.
func headerDeliveryCount(d amqp.Delivery) (count int, ok bool) {
	switch v := d.Headers["x-delivery-count"].(type) {
	case int:
		return v, true
	case int8:
		return int(v), true
	case int16:
		return int(v), true
	case int32:
		return int(v), true
	case int64:
		return int(v), true
	case uint8:
		return int(v), true
	case uint16:
		return int(v), true
	case uint32:
		return int(v), true
	case uint64:
		if v > math.MaxInt {
			return 0, false
		}
		return int(v), true
	}
	return 0, false
}

func (c *consumer) onHandlerError(err error) {
	if c.cfg.ErrorHandler != nil {
		c.cfg.ErrorHandler(err)
		return
	}
	slog.Warn("rabbitmq: consumer error", "err", err)
}

// handlerFailed reports a failed handler. With no ErrorHandler the log line
// leaves the handler's error out, as it may hold message content; it names the
// message instead. Set ErrorHandler to see the error.
func (c *consumer) handlerFailed(queue string, d amqp.Delivery, err error) {
	if c.cfg.ErrorHandler != nil {
		c.cfg.ErrorHandler(err)
		return
	}
	slog.Warn("rabbitmq: handler failed",
		"queue", queue, "exchange", d.Exchange, "routing_key", d.RoutingKey,
		"message_id", d.MessageId, "attempt", DeliveryAttempt(d))
}

// reportSettle surfaces a failed Ack or Nack: the broker will redeliver.
func (c *consumer) reportSettle(err error) {
	if err != nil {
		c.onHandlerError(fmt.Errorf("rabbitmq: settle delivery: %w", err))
	}
}

// Consume consumes queue sequentially until ctx is cancelled.
//
// It returns ctx.Err() when ctx ends and nil after Close. If the delivery channel
// closes for any other reason (connection or channel lost, queue deleted) it
// returns an error wrapping amqp.ErrClosed; reconnecting is up to the caller.
func (c *consumer) Consume(ctx context.Context, queue string, handler MessageHandler) error {
	return c.ConsumeWithConcurrency(ctx, queue, 1, handler)
}

// ConsumeWithConcurrency consumes queue with worker goroutines.
func (c *consumer) ConsumeWithConcurrency(ctx context.Context, queue string, concurrency int, handler MessageHandler) error {
	if c == nil || c.channel == nil {
		return ErrNotInitialized
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if err := c.cfg.checkPoisonPolicy(); err != nil {
		return err
	}
	// The broker hands out at most PrefetchCount unacknowledged messages, so a
	// smaller prefetch would silently cap the concurrency at PrefetchCount.
	prefetch := max(c.cfg.PrefetchCount, concurrency)
	if err := c.channel.Qos(prefetch, 0, c.cfg.PrefetchGlobal); err != nil {
		return fmt.Errorf("rabbitmq qos: %w", err)
	}
	deliveries, err := c.channel.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("rabbitmq consume: %w", err)
	}

	msgCh := make(chan amqp.Delivery, concurrency*2)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range msgCh {
				err := func() (err error) {
					defer func() {
						if rec := recover(); rec != nil {
							err = fmt.Errorf("rabbitmq: handler panic: %v", rec)
						}
					}()
					return handler(ctx, d)
				}()
				if err != nil {
					// A failure while stopping may be caused by the stop itself.
					c.reportSettle(d.Nack(false, ctx.Err() != nil || c.shouldRequeue(d)))
					c.handlerFailed(queue, d, err)
				} else {
					c.reportSettle(d.Ack(false))
				}
			}
		}()
	}

	var loopErr error
	for {
		select {
		case <-ctx.Done():
			loopErr = ctx.Err()
			goto done
		case d, ok := <-deliveries:
			if !ok {
				if !c.closed.Load() {
					loopErr = fmt.Errorf("rabbitmq: delivery channel closed: %w", amqp.ErrClosed)
				}
				goto done
			}
			select {
			case msgCh <- d:
			case <-ctx.Done():
				// Hand the unprocessed delivery back so it is not stuck unacked.
				c.reportSettle(d.Nack(false, true))
				loopErr = ctx.Err()
				goto done
			}
		}
	}
done:
	close(msgCh)
	wg.Wait()
	return loopErr
}

// EnsureQueue declares a durable queue with Config.QueueArgs.
func (c *consumer) EnsureQueue(name string) error {
	if c == nil || c.channel == nil {
		return ErrNotInitialized
	}
	_, err := c.channel.QueueDeclare(name, true, false, false, false, c.cfg.QueueArgs)
	return err
}

// Close closes channel and connection.
func (c *consumer) Close() error {
	if c == nil {
		return nil
	}
	c.closed.Store(true)
	var err error
	if c.channel != nil {
		err = c.channel.Close()
	}
	if c.conn != nil {
		if e := c.conn.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}

// NotifyClose exposes connection close notifications for reconnect logic.
func (c *consumer) NotifyClose() <-chan *amqp.Error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.NotifyClose()
}
