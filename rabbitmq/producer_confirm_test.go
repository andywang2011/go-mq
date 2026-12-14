package rabbitmq

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// fakeWaiter is a controllable publisher confirmation.
type fakeWaiter struct {
	ack chan bool
}

func (w *fakeWaiter) WaitContext(ctx context.Context) (bool, error) {
	select {
	case a := <-w.ack:
		return a, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

// confirmChannel fakes an AMQP channel in confirm mode.
type confirmChannel struct {
	mu         sync.Mutex
	confirmOn  bool
	confirmErr error
	returns    chan amqp.Return
	mandatory  []bool
	plain      int
	// onPublish decides what the broker does with each confirmed publish.
	onPublish func(w *fakeWaiter, msg amqp.Publishing)
}

func (c *confirmChannel) PublishWithContext(_ context.Context, _, _ string, mandatory, _ bool, _ amqp.Publishing) error {
	c.mu.Lock()
	c.plain++
	c.mandatory = append(c.mandatory, mandatory)
	c.mu.Unlock()
	return nil
}

func (c *confirmChannel) PublishWithConfirm(_ context.Context, _, _ string, mandatory, _ bool, msg amqp.Publishing) (confirmWaiter, error) {
	c.mu.Lock()
	c.mandatory = append(c.mandatory, mandatory)
	c.mu.Unlock()
	w := &fakeWaiter{ack: make(chan bool, 1)}
	if c.onPublish != nil {
		go c.onPublish(w, msg)
	}
	return w, nil
}

func (c *confirmChannel) Confirm(bool) error {
	if c.confirmErr != nil {
		return c.confirmErr
	}
	c.confirmOn = true
	return nil
}

func (c *confirmChannel) NotifyReturn(r chan amqp.Return) chan amqp.Return {
	c.returns = r
	return r
}

func (c *confirmChannel) Close() error { return nil }

func newTestProducer(t *testing.T, cfg Config, ch *confirmChannel) Producer {
	t.Helper()
	oldConn, oldOpen := newConnForProducer, openPublishChannel
	t.Cleanup(func() { newConnForProducer, openPublishChannel = oldConn, oldOpen })
	newConnForProducer = func(context.Context, Config) (*Conn, error) { return &Conn{}, nil }
	openPublishChannel = func(*Conn) (publishChannel, error) { return ch, nil }
	if cfg.URL == "" {
		cfg.URL = "amqp://x"
	}
	if cfg.PublishChannels == 0 {
		cfg.PublishChannels = 1 // every lane shares the one fake channel
	}
	p, err := NewProducer(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// S-111 ①: NewProducer turns confirms on, Publish waits for the ack.
func TestPublish_waitsForBrokerConfirm(t *testing.T) {
	release := make(chan struct{})
	ch := &confirmChannel{onPublish: func(w *fakeWaiter, _ amqp.Publishing) {
		<-release
		w.ack <- true
	}}
	p := newTestProducer(t, Config{}, ch)
	if !ch.confirmOn {
		t.Fatal("NewProducer did not put the channel in confirm mode")
	}
	done := make(chan error, 1)
	go func() { done <- p.Publish(context.Background(), "ex", "rk", []byte("x")) }()
	select {
	case err := <-done:
		t.Fatalf("Publish returned (%v) before the broker confirmed", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestPublish_nackIsError(t *testing.T) {
	ch := &confirmChannel{onPublish: func(w *fakeWaiter, _ amqp.Publishing) { w.ack <- false }}
	p := newTestProducer(t, Config{}, ch)
	if err := p.Publish(context.Background(), "ex", "rk", []byte("x")); !errors.Is(err, ErrPublishNacked) {
		t.Fatalf("want ErrPublishNacked, got %v", err)
	}
}

// S-111 ②: mandatory by default; a basic.return becomes an error.
func TestPublish_unroutableIsError(t *testing.T) {
	ch := &confirmChannel{}
	ch.onPublish = func(w *fakeWaiter, msg amqp.Publishing) {
		// RabbitMQ sends basic.return before basic.ack for an unroutable mandatory message.
		ch.returns <- amqp.Return{ReplyCode: 312, ReplyText: "NO_ROUTE", Exchange: "ex", RoutingKey: "rk", Body: msg.Body}
		w.ack <- true
	}
	p := newTestProducer(t, Config{}, ch)
	err := p.Publish(context.Background(), "ex", "rk", []byte("x"))
	if !errors.Is(err, ErrUnroutable) {
		t.Fatalf("want ErrUnroutable, got %v", err)
	}
	if len(ch.mandatory) != 1 || !ch.mandatory[0] {
		t.Fatalf("mandatory flags=%v, want [true]", ch.mandatory)
	}
}

func TestPublish_ctxCancelWhileWaiting(t *testing.T) {
	ch := &confirmChannel{} // broker never answers
	p := newTestProducer(t, Config{}, ch)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := p.Publish(ctx, "ex", "rk", []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline exceeded, got %v", err)
	}
}

func TestNewProducer_confirmUnsupportedFails(t *testing.T) {
	oldConn, oldOpen := newConnForProducer, openPublishChannel
	defer func() { newConnForProducer, openPublishChannel = oldConn, oldOpen }()
	newConnForProducer = func(context.Context, Config) (*Conn, error) { return &Conn{}, nil }
	openPublishChannel = func(*Conn) (publishChannel, error) {
		return &confirmChannel{confirmErr: errors.New("not supported")}, nil
	}
	if _, err := NewProducer(context.Background(), Config{URL: "amqp://x"}); err == nil {
		t.Fatal("NewProducer must fail when confirm mode cannot be enabled")
	}
}

// Explicit opt-outs keep the old at-most-once / non-mandatory behaviour.
func TestPublish_optOuts(t *testing.T) {
	ch := &confirmChannel{}
	p := newTestProducer(t, Config{DisablePublisherConfirms: true, AllowUnroutable: true}, ch)
	if ch.confirmOn {
		t.Fatal("confirm mode enabled despite DisablePublisherConfirms")
	}
	if err := p.Publish(context.Background(), "ex", "rk", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if ch.plain != 1 || ch.mandatory[0] {
		t.Fatalf("plain=%d mandatory=%v", ch.plain, ch.mandatory)
	}
}
