package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/andywang2011/go-mq/nsq"
	nsqio "github.com/nsqio/go-nsq"
)

// S-077: a nil handler must be rejected instead of panicking inside the NSQ loop.
func TestConsumerRunNilHandlerRejected(t *testing.T) {
	t.Parallel()
	factoryCalled := false
	c := NewConsumer(func(context.Context, string, nsqio.Handler) (nsq.Consumer, error) {
		factoryCalled = true
		return &fakeNSQConsumer{stopCh: make(chan int)}, nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := c.Run(ctx, "orders", nil)
	if !errors.Is(err, ErrNilHandler) {
		t.Fatalf("want ErrNilHandler, got %v", err)
	}
	if factoryCalled {
		t.Fatal("factory must not be called for a nil handler")
	}
}
