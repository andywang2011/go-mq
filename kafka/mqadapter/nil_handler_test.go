package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/andywang2011/go-mq/kafka"
)

// S-077: a nil handler must be rejected, never acknowledged.
func TestConsumerRunNilHandlerRejected(t *testing.T) {
	t.Parallel()
	factoryCalled := false
	c := NewConsumer(func(context.Context, string, kafka.ConsumerHandler) (kafka.GroupConsumer, error) {
		factoryCalled = true
		return &fakeGroupConsumer{started: make(chan struct{})}, nil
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

func TestBridgeHandlerNilDoesNotAck(t *testing.T) {
	t.Parallel()
	b := &bridgeHandler{}
	err := b.HandleMessage(context.Background(), &sarama.ConsumerMessage{Topic: "t", Value: []byte("x")})
	if err == nil {
		t.Fatal("nil handler must return an error so the message is not marked")
	}
}
