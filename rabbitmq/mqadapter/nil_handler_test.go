package mqadapter

import (
	"context"
	"errors"
	"testing"
)

// S-077: a nil handler must be rejected up front, not recovered into a Nack per delivery.
func TestConsumerRunNilHandlerRejected(t *testing.T) {
	t.Parallel()
	fake := &fakeRabbitConsumer{}
	c := &Consumer{inner: fake}
	err := c.Run(context.Background(), "orders", nil)
	if !errors.Is(err, ErrNilHandler) {
		t.Fatalf("want ErrNilHandler, got %v", err)
	}
	if fake.handler != nil {
		t.Fatal("Consume must not be called for a nil handler")
	}
}
