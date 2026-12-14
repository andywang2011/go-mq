package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/nsq"
	nsqio "github.com/nsqio/go-nsq"
)

type fakeNSQConsumer struct {
	stopCh chan int
	stop   bool
}

func (f *fakeNSQConsumer) Stop() {
	if f.stop {
		return
	}
	f.stop = true
	close(f.stopCh)
}
func (f *fakeNSQConsumer) StopChan() <-chan int  { return f.stopCh }
func (f *fakeNSQConsumer) ChangeMaxInFlight(int) {}
func (f *fakeNSQConsumer) IsStarved() bool       { return false }
func (f *fakeNSQConsumer) Stats() *nsqio.ConsumerStats {
	return nil
}

var _ nsq.Consumer = (*fakeNSQConsumer)(nil)

func TestConsumerRunStopsOnCancel(t *testing.T) {
	t.Parallel()
	handlerCh := make(chan nsqio.Handler, 1)
	c := NewConsumer(func(_ context.Context, topic string, handler nsqio.Handler) (nsq.Consumer, error) {
		if topic != "orders" {
			t.Fatalf("topic = %q", topic)
		}
		handlerCh <- handler
		return &fakeNSQConsumer{stopCh: make(chan int)}, nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- c.Run(ctx, "orders", func(_ context.Context, msg mq.Message) error {
			if string(msg.Body) != "x" {
				return errors.New("bad body")
			}
			return nil
		})
	}()

	var h nsqio.Handler
	select {
	case h = <-handlerCh:
	case <-time.After(time.Second):
		t.Fatal("factory not called")
	}
	if err := h.HandleMessage(&nsqio.Message{Body: []byte("x")}); err != nil {
		t.Fatalf("handler: %v", err)
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return")
	}
}

func TestConsumerRunRecoversPanic(t *testing.T) {
	t.Parallel()
	handlerCh := make(chan nsqio.Handler, 1)
	c := NewConsumer(func(_ context.Context, _ string, handler nsqio.Handler) (nsq.Consumer, error) {
		handlerCh <- handler
		return &fakeNSQConsumer{stopCh: make(chan int)}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = c.Run(ctx, "t", func(context.Context, mq.Message) error { panic("boom") })
	}()
	var h nsqio.Handler
	select {
	case h = <-handlerCh:
	case <-time.After(time.Second):
		t.Fatal("factory not called")
	}
	if err := h.HandleMessage(&nsqio.Message{Body: []byte("1")}); err == nil {
		t.Fatal("expected panic error")
	}
	cancel()
}

func TestNewConsumerNil(t *testing.T) {
	t.Parallel()
	if NewConsumer(nil) != nil {
		t.Fatal("expected nil")
	}
}

func TestConsumerClose(t *testing.T) {
	t.Parallel()
	fake := &fakeNSQConsumer{stopCh: make(chan int)}
	c := &Consumer{current: fake}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !fake.stop {
		t.Fatal("expected Stop")
	}
}

func TestConsumerRunFillsDelivery(t *testing.T) {
	t.Parallel()
	handlerCh := make(chan nsqio.Handler, 1)
	c := NewConsumer(func(_ context.Context, _ string, handler nsqio.Handler) (nsq.Consumer, error) {
		handlerCh <- handler
		return &fakeNSQConsumer{stopCh: make(chan int)}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	got := make(chan mq.Message, 1)
	go func() {
		_ = c.Run(ctx, "t", func(_ context.Context, m mq.Message) error { got <- m; return nil })
	}()
	h := <-handlerCh
	m := &nsqio.Message{Body: []byte("x"), Attempts: 3}
	copy(m.ID[:], "0123456789abcdef")
	if err := h.HandleMessage(m); err != nil {
		t.Fatal(err)
	}
	if d := (<-got).Delivery; d.ID != "0123456789abcdef" || d.Attempt != 3 {
		t.Fatalf("Delivery = %+v", d)
	}
}
