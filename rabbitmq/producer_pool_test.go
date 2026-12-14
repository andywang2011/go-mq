package rabbitmq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// scriptChannel is a publishChannel whose publish and confirm are scripted.
type scriptChannel struct {
	publish func() (confirmWaiter, error)
	closed  atomic.Bool
}

func (s *scriptChannel) PublishWithContext(context.Context, string, string, bool, bool, amqp.Publishing) error {
	_, err := s.publish()
	return err
}
func (s *scriptChannel) PublishWithConfirm(context.Context, string, string, bool, bool, amqp.Publishing) (confirmWaiter, error) {
	return s.publish()
}
func (s *scriptChannel) Confirm(bool) error                               { return nil }
func (s *scriptChannel) NotifyReturn(c chan amqp.Return) chan amqp.Return { return c }
func (s *scriptChannel) Close() error                                     { s.closed.Store(true); return nil }

type okWaiter struct{}

func (okWaiter) WaitContext(context.Context) (bool, error) { return true, nil }

type errWaiter struct{ err error }

func (w errWaiter) WaitContext(context.Context) (bool, error) { return false, w.err }

func withChannels(t *testing.T, conns func() *Conn, open func(*Conn) (publishChannel, error)) {
	t.Helper()
	oldConn, oldOpen := newConnForProducer, openPublishChannel
	t.Cleanup(func() { newConnForProducer, openPublishChannel = oldConn, oldOpen })
	newConnForProducer = func(context.Context, Config) (*Conn, error) { return conns(), nil }
	openPublishChannel = open
}

// Publishes wait for their confirm on separate channels at the same time.
func TestPublish_confirmsOverlapAcrossChannels(t *testing.T) {
	const lanes = 3
	var inFlight, peak atomic.Int32
	release := make(chan struct{})
	withChannels(t, func() *Conn { return &Conn{} }, func(*Conn) (publishChannel, error) {
		return &scriptChannel{publish: func() (confirmWaiter, error) {
			n := inFlight.Add(1)
			for {
				old := peak.Load()
				if n <= old || peak.CompareAndSwap(old, n) {
					break
				}
			}
			return waiterFunc(func(ctx context.Context) (bool, error) {
				select {
				case <-release:
					inFlight.Add(-1)
					return true, nil
				case <-ctx.Done():
					return false, ctx.Err()
				}
			}), nil
		}}, nil
	})
	p, err := NewProducer(context.Background(), Config{URL: "amqp://x", PublishChannels: lanes})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < lanes; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p.Publish(context.Background(), "ex", "rk", nil); err != nil {
				t.Error(err)
			}
		}()
	}
	deadline := time.Now().Add(2 * time.Second)
	for peak.Load() < lanes && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	wg.Wait()
	if peak.Load() != lanes {
		t.Fatalf("%d publishes waited at once, want %d: publishes are still serialised", peak.Load(), lanes)
	}
}

type waiterFunc func(ctx context.Context) (bool, error)

func (f waiterFunc) WaitContext(ctx context.Context) (bool, error) { return f(ctx) }

func TestConfigPublishChannelsDefault(t *testing.T) {
	c := Config{URL: "amqp://x"}
	if err := c.Validate(); err != nil || c.PublishChannels != defaultPublishChannels {
		t.Fatalf("PublishChannels = %d, err %v", c.PublishChannels, err)
	}
	c = Config{URL: "amqp://x", PublishChannels: -1}
	if c.Validate() == nil {
		t.Fatal("negative PublishChannels accepted")
	}
}

// A channel the broker closed is reopened, and a publish whose frame never left
// is retried once on the fresh channel.
func TestPublish_reopensAClosedChannelAndRetriesAnUnsentPublish(t *testing.T) {
	var opens atomic.Int32
	withChannels(t, func() *Conn { return &Conn{} }, func(*Conn) (publishChannel, error) {
		if opens.Add(1) == 1 {
			return &scriptChannel{publish: func() (confirmWaiter, error) { return nil, amqp.ErrClosed }}, nil
		}
		return &scriptChannel{publish: func() (confirmWaiter, error) { return okWaiter{}, nil }}, nil
	})
	p, err := NewProducer(context.Background(), Config{URL: "amqp://x", PublishChannels: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), "ex", "rk", nil); err != nil {
		t.Fatalf("an unsent publish on a closed channel must be retried on a fresh one: %v", err)
	}
	if opens.Load() != 2 {
		t.Fatalf("channels opened = %d, want 2", opens.Load())
	}
}

// Once the frame may have reached the broker a retry could duplicate it: the
// error is returned and the next publish heals the channel.
func TestPublish_doesNotRetryAfterTheFrameWasSent(t *testing.T) {
	var published, opens atomic.Int32
	withChannels(t, func() *Conn { return &Conn{} }, func(*Conn) (publishChannel, error) {
		first := opens.Add(1) == 1
		return &scriptChannel{publish: func() (confirmWaiter, error) {
			published.Add(1)
			if first {
				return errWaiter{err: amqp.ErrClosed}, nil
			}
			return okWaiter{}, nil
		}}, nil
	})
	p, err := NewProducer(context.Background(), Config{URL: "amqp://x", PublishChannels: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), "ex", "rk", nil); !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("err = %v", err)
	}
	if published.Load() != 1 {
		t.Fatalf("published %d times: a sent frame was retried", published.Load())
	}
	if err := p.Publish(context.Background(), "ex", "rk", nil); err != nil {
		t.Fatalf("the next publish must use a reopened channel: %v", err)
	}
	if opens.Load() != 2 {
		t.Fatalf("channels opened = %d, want 2", opens.Load())
	}
}

// A lost connection is replaced by the next publish.
func TestPublish_reconnectsALostConnection(t *testing.T) {
	var conns atomic.Int32
	var lost atomic.Bool
	withChannels(t, func() *Conn {
		conns.Add(1)
		return &Conn{lost: lost.Load}
	}, func(*Conn) (publishChannel, error) {
		return &scriptChannel{publish: func() (confirmWaiter, error) { return okWaiter{}, nil }}, nil
	})
	p, err := NewProducer(context.Background(), Config{URL: "amqp://x", PublishChannels: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(context.Background(), "ex", "rk", nil); err != nil {
		t.Fatal(err)
	}
	lost.Store(true)
	// The replacement connection is healthy.
	newConnForProducer = func(context.Context, Config) (*Conn, error) {
		conns.Add(1)
		lost.Store(false)
		return &Conn{lost: lost.Load}, nil
	}
	if err := p.Publish(context.Background(), "ex", "rk", nil); err != nil {
		t.Fatal(err)
	}
	if conns.Load() != 2 {
		t.Fatalf("connections = %d, want 2 (one reconnect)", conns.Load())
	}
}

func TestPublish_afterCloseIsRefused(t *testing.T) {
	withChannels(t, func() *Conn { return &Conn{} }, func(*Conn) (publishChannel, error) {
		return &scriptChannel{publish: func() (confirmWaiter, error) { return nil, amqp.ErrClosed }}, nil
	})
	p, _ := NewProducer(context.Background(), Config{URL: "amqp://x", PublishChannels: 1})
	_ = p.Close()
	if err := p.Publish(context.Background(), "ex", "rk", nil); !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("err = %v", err)
	}
}
