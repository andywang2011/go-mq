package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// returnBuffer holds basic.return frames until Publish reads them. It must be
// buffered: the amqp091 reader blocks on this channel, and RabbitMQ sends the
// return before the ack, so the return is already buffered when the confirm
// resolves.
const returnBuffer = 64

// lane is one publishing channel. A lane carries one publish at a time, so a
// basic.return can be attributed to the message in flight. A Publish takes a
// free lane, which lets Config.PublishChannels publishes wait for the broker's
// confirm at once instead of one per round trip.
type lane struct {
	ch      publishChannel
	returns chan amqp.Return
	broken  bool // the channel or its connection was lost: reopen before use
}

type producer struct {
	cfg       Config
	connect   func(context.Context, Config) (*Conn, error)
	confirms  bool
	mandatory bool

	mu     sync.Mutex // guards conn, closed and the lanes' channels
	conn   *Conn
	closed bool
	all    []*lane
	lanes  chan *lane // the lanes not in use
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
	n := cfg.PublishChannels
	if n < 1 {
		n = 1
	}
	p := &producer{
		cfg:       cfg,
		connect:   connect,
		conn:      conn,
		confirms:  !cfg.DisablePublisherConfirms,
		mandatory: !cfg.DisablePublisherConfirms && !cfg.AllowUnroutable, // returns can only be attributed with confirms on
		lanes:     make(chan *lane, n),
	}
	for i := 0; i < n; i++ {
		l, err := p.newLane(conn)
		if err != nil {
			_ = p.Close()
			return nil, err
		}
		p.all = append(p.all, l)
		p.lanes <- l
	}
	return p, nil
}

// newLane opens a publishing channel on conn.
func (p *producer) newLane(conn *Conn) (*lane, error) {
	ch, err := openPublishChannel(conn)
	if err != nil {
		return nil, fmt.Errorf("rabbitmq channel: %w", err)
	}
	l := &lane{ch: ch}
	if p.confirms {
		if err := ch.Confirm(false); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("rabbitmq confirm mode: %w", err)
		}
		if p.mandatory {
			l.returns = ch.NotifyReturn(make(chan amqp.Return, returnBuffer))
		}
	}
	return l, nil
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
//
// Up to Config.PublishChannels publishes wait for their confirm at the same
// time. A lost connection or channel is reopened by the next Publish; a publish
// that failed before its frame was written is retried once on the fresh channel,
// one that may have reached the broker is not.
func (p *producer) Publish(ctx context.Context, exchange, routingKey string, body []byte, opts ...PublishOption) error { //nolint:contextcheck // a nil ctx from legacy callers is tolerated and replaced by Background
	if p == nil || p.lanes == nil {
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
	var l *lane
	select {
	case l = <-p.lanes:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { p.lanes <- l }()

	for attempt := 0; ; attempt++ {
		if l.broken || p.connLost() {
			if err := p.heal(ctx, l); err != nil {
				return err
			}
		}
		sent, err := p.publishOn(ctx, l, exchange, routingKey, msg)
		if err == nil {
			return nil
		}
		if errors.Is(err, amqp.ErrClosed) {
			l.broken = true
			if !sent && attempt == 0 {
				continue
			}
		}
		return err
	}
}

// publishOn publishes on l. sent is false when the frame certainly did not
// leave, so the caller may retry on another channel.
func (p *producer) publishOn(ctx context.Context, l *lane, exchange, routingKey string, msg amqp.Publishing) (sent bool, err error) {
	if !p.confirms {
		err = l.ch.PublishWithContext(ctx, exchange, routingKey, p.mandatory, false, msg)
		return err == nil, err
	}
	drainReturns(l, msg.MessageId) // stale returns of earlier, timed-out publishes
	w, err := l.ch.PublishWithConfirm(ctx, exchange, routingKey, p.mandatory, false, msg)
	if err != nil {
		return false, err
	}
	acked, err := w.WaitContext(ctx)
	if err != nil {
		return true, err
	}
	if r := drainReturns(l, msg.MessageId); r != nil {
		return true, fmt.Errorf("%w: exchange=%q routing_key=%q: %d %s", ErrUnroutable, r.Exchange, r.RoutingKey, r.ReplyCode, r.ReplyText)
	}
	if !acked {
		if p.connLost() {
			l.broken = true
		}
		return true, fmt.Errorf("%w: exchange=%q routing_key=%q", ErrPublishNacked, exchange, routingKey)
	}
	return true, nil
}

func (p *producer) connLost() bool {
	p.mu.Lock()
	c := p.conn
	p.mu.Unlock()
	return c.IsClosed()
}

// heal reopens l's channel, first reconnecting when the connection was lost.
func (p *producer) heal(ctx context.Context, l *lane) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return ErrNotInitialized
	}
	if p.conn == nil || p.conn.IsClosed() {
		conn, err := p.connect(ctx, p.cfg)
		if err != nil {
			return fmt.Errorf("rabbitmq reconnect: %w", err)
		}
		if old := p.conn; old != nil {
			_ = old.Close()
		}
		p.conn = conn
	}
	_ = l.ch.Close()
	fresh, err := p.newLane(p.conn)
	if err != nil {
		return err
	}
	*l = *fresh
	return nil
}

// drainReturns empties l's return buffer and returns the last return that
// matches messageID (any return when messageID is empty).
func drainReturns(l *lane, messageID string) *amqp.Return {
	if l.returns == nil {
		return nil
	}
	var match *amqp.Return
	for {
		select {
		case r, ok := <-l.returns:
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

// Close closes the channels and the connection.
func (p *producer) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	var err error
	for _, l := range p.all {
		if l.ch != nil {
			if e := l.ch.Close(); e != nil && err == nil {
				err = e
			}
		}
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
