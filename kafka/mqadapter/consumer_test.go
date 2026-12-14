package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/kafka"
)

type fakeGroupConsumer struct {
	started chan struct{}
	err     error
}

func (f *fakeGroupConsumer) Start(ctx context.Context) error {
	close(f.started)
	if f.err != nil {
		return f.err
	}
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeGroupConsumer) Close() error { return nil }

func TestConsumerRunCallsStart(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	var gotTopic string
	var gotHandler kafka.ConsumerHandler
	c := NewConsumer(func(_ context.Context, topic string, handler kafka.ConsumerHandler) (kafka.GroupConsumer, error) {
		gotTopic = topic
		gotHandler = handler
		return &fakeGroupConsumer{started: started}, nil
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

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Start was not called")
	}
	if gotTopic != "orders" {
		t.Fatalf("topic = %q", gotTopic)
	}
	if err := gotHandler.HandleMessage(context.Background(), &sarama.ConsumerMessage{
		Topic: "orders",
		Value: []byte("x"),
		Key:   []byte("k"),
		Headers: []*sarama.RecordHeader{{
			Key:   []byte(mq.HeaderTraceID),
			Value: []byte("tr"),
		}},
	}); err != nil {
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
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestConsumerRunRecoversPanic(t *testing.T) {
	t.Parallel()
	handlerCh := make(chan kafka.ConsumerHandler, 1)
	c := NewConsumer(func(_ context.Context, _ string, handler kafka.ConsumerHandler) (kafka.GroupConsumer, error) {
		handlerCh <- handler
		return &fakeGroupConsumer{started: make(chan struct{})}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = c.Run(ctx, "t", func(context.Context, mq.Message) error {
			panic("boom")
		})
	}()
	var gotHandler kafka.ConsumerHandler
	select {
	case gotHandler = <-handlerCh:
	case <-time.After(time.Second):
		t.Fatal("handler not set")
	}
	err := gotHandler.HandleMessage(context.Background(), &sarama.ConsumerMessage{Value: []byte("1")})
	if err == nil {
		t.Fatal("expected panic error")
	}
}

func TestNewConsumerNil(t *testing.T) {
	t.Parallel()
	if NewConsumer(nil) != nil {
		t.Fatal("expected nil")
	}
}

func TestFromSaramaNil(t *testing.T) {
	t.Parallel()
	if m := fromSarama(nil); m.Topic != "" || m.Body != nil {
		t.Fatalf("unexpected %+v", m)
	}
}

func TestFromSaramaFillsDeliveryID(t *testing.T) {
	m := fromSarama(&sarama.ConsumerMessage{Topic: "orders", Partition: 3, Offset: 42})
	if m.Delivery.ID != "orders/3/42" || m.Delivery.Attempt != 0 {
		t.Fatalf("Delivery = %+v", m.Delivery)
	}
}
