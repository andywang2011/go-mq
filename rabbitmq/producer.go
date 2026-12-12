package rabbitmq

import (
	"context"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// returnBuffer holds basic.return frames until Publish reads them. It must be
// buffered: the amqp091 reader blocks on this channel, and RabbitMQ sends the
// return before the ack, so the return is already buffered when the confirm
// resolves.
const returnBuffer = 64

type producer struct {
	conn    *Conn
	channel publishChannel

	confirms  bool
	mandatory bool
	returns   chan amqp.Return

	// mu serialises publishes so a basic.return can be attributed to the
	// message in flight.
	mu sync.Mutex
}

var _ Producer = (*producer)(nil)

var openConsumeChannel = func(c *Conn) (consumeChannel, error) {
	ch, err := c.Channel()
	if err != nil {
		return nil, err
	}
	return ch, nil
}

var (
	newConnForProducer = NewConn
	openPublishChannel = func(c *Conn) (publishChannel, error) {
		ch, err := c.Channel()
		if err != nil {
			return nil, err
		}
		return amqpPublishChannel{Channel: ch}, nil
	}
)

func newProducerFromConn(ctx context.Context, cfg Config, connect func(context.Context, Config) (*Conn, error)) (Producer, error) {
	conn, err := connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	ch, err := openPublishChannel(conn)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}
	p := &producer{conn: conn, channel: ch}
	if !cfg.DisablePublisherConfirms {
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, fmt.Errorf("rabbitmq confirm mode: %w", err)
		}
		p.confirms = true
		// Returns can only be attributed while confirms are on.
		p.mandatory = !cfg.AllowUnroutable
		if p.mandatory {
			p.returns = ch.NotifyReturn(make(chan amqp.Return, returnBuffer))
		}
	}
	return p, nil
}

// NewProducer creates a producer (returns mock-friendly Producer interface).
// The config is validated before connecting; ctx bounds the connect.
func NewProducer(ctx context.Context, cfg Config) (Producer, error) {
	cfg, err := prepareConfig(cfg)
	if err != nil {
		return nil, err
	}
	return newProducerFromConn(ctxOrBackground(ctx), cfg, newConnForProducer)
}

// NewProducerWithRetry creates a producer with exponential-backoff startup retry.
// Retries stop as soon as ctx is cancelled.
func NewProducerWithRetry(ctx context.Context, cfg Config) (Producer, error) {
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
	var producer Producer
	var lastErr error
	err = rm.execute(ctx, func(ctx context.Context) error {
		p, err := NewProducer(ctx, cfg)
		if err != nil {
			lastErr = err
			return err
		}
		producer = p
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("rabbitmq producer retry failed after %d attempts: %w", retry.MaxAttempts, lastErr)
	}
	return producer, nil
}

// Publish publishes a message.
//
// By default (publisher confirms on, mandatory on) Publish returns nil only
// after the broker acked the message: a nack or a closed channel gives
// ErrPublishNacked, a message with no bound queue gives ErrUnroutable, and
// ctx ending first gives ctx.Err() (the outcome is then unknown; retrying may
// duplicate the message). With Config.DisablePublisherConfirms it returns once
// the frame is written (at-most-once).
func (p *producer) Publish(ctx context.Context, exchange, routingKey string, body []byte, opts ...PublishOption) error { //nolint:contextcheck // a nil ctx from legacy callers is tolerated and replaced by Background
	if p == nil || p.channel == nil {
		return ErrNotInitialized
	}
	if ctx == nil {
		ctx = context.Background()
	}
	msg := amqp.Publishing{
		ContentType:  "application/octet-stream",
		Body:         body,
		DeliveryMode: amqp.Persistent,
	}
	for _, o := range opts {
		o(&msg)
	}
	if !p.confirms {
		return p.channel.PublishWithContext(ctx, exchange, routingKey, p.mandatory, false, msg)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.drainReturns(msg.MessageId) // stale returns of earlier, timed-out publishes
	w, err := p.channel.PublishWithConfirm(ctx, exchange, routingKey, p.mandatory, false, msg)
	if err != nil {
		return err
	}
	acked, err := w.WaitContext(ctx)
	if err != nil {
		return err
	}
	if r := p.drainReturns(msg.MessageId); r != nil {
		return fmt.Errorf("%w: exchange=%q routing_key=%q: %d %s", ErrUnroutable, r.Exchange, r.RoutingKey, r.ReplyCode, r.ReplyText)
	}
	if !acked {
		return fmt.Errorf("%w: exchange=%q routing_key=%q", ErrPublishNacked, exchange, routingKey)
	}
	return nil
}

// drainReturns empties the return buffer and returns the last return that
// matches messageID (any return when messageID is empty).
func (p *producer) drainReturns(messageID string) *amqp.Return {
	if p.returns == nil {
		return nil
	}
	var match *amqp.Return
	for {
		select {
		case r, ok := <-p.returns:
			if !ok {
				return match
			}
			if messageID == "" || r.MessageId == messageID {
				r := r
				match = &r
			}
		default:
			return match
		}
	}
}

// Close closes the channel and connection.
func (p *producer) Close() error {
	if p == nil {
		return nil
	}
	var err error
	if p.channel != nil {
		err = p.channel.Close()
	}
	if p.conn != nil {
		if e := p.conn.Close(); e != nil && err == nil {
			err = e
		}
	}
	return err
}

// PublishOption configures a published message.
type PublishOption func(*amqp.Publishing)

// WithContentType sets Content-Type.
func WithContentType(ct string) PublishOption {
	return func(p *amqp.Publishing) { p.ContentType = ct }
}

// WithJSON sets application/json.
func WithJSON() PublishOption {
	return WithContentType("application/json")
}
