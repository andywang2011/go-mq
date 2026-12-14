package mqadapter

import (
	"context"
	"errors"
	"testing"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeRabbitConsumer struct {
	queue   string
	handler rabbitmq.MessageHandler
	err     error
}

func (f *fakeRabbitConsumer) Consume(_ context.Context, queue string, handler rabbitmq.MessageHandler) error {
	f.queue = queue
	f.handler = handler
	return f.err
}

func (f *fakeRabbitConsumer) Close() error { return nil }

func TestConsumerRunCallsConsume(t *testing.T) {
	t.Parallel()
	fake := &fakeRabbitConsumer{}
	c := &Consumer{inner: fake}
	called := false
	err := c.Run(context.Background(), "orders", func(_ context.Context, msg mq.Message) error {
		called = true
		if msg.Topic != "orders" || string(msg.Body) != "x" || msg.Key != "mid" {
			t.Fatalf("msg = %+v", msg)
		}
		if msg.Headers[mq.HeaderTraceID] != "t1" {
			t.Fatalf("headers = %+v", msg.Headers)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if fake.queue != "orders" || fake.handler == nil {
		t.Fatalf("Consume not wired: %+v", fake)
	}
	if err := fake.handler(context.Background(), amqp.Delivery{
		MessageId: "mid",
		Body:      []byte("x"),
		Headers:   amqp.Table{mq.HeaderTraceID: "t1"},
	}); err != nil {
		t.Fatalf("handler: %v", err)
	}
	if !called {
		t.Fatal("handler not called")
	}
}

func TestConsumerRunRecoversPanic(t *testing.T) {
	t.Parallel()
	fake := &fakeRabbitConsumer{}
	c := &Consumer{inner: fake}
	if err := c.Run(context.Background(), "q", func(context.Context, mq.Message) error {
		panic("boom")
	}); err != nil {
		t.Fatalf("Run setup: %v", err)
	}
	err := fake.handler(context.Background(), amqp.Delivery{Body: []byte("1")})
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

func TestConsumerRunNil(t *testing.T) {
	t.Parallel()
	var c *Consumer
	if err := c.Run(context.Background(), "q", nil); err == nil {
		t.Fatal("expected error")
	}
}

func TestConsumerRunError(t *testing.T) {
	t.Parallel()
	want := errors.New("consume fail")
	c := &Consumer{inner: &fakeRabbitConsumer{err: want}}
	if err := c.Run(context.Background(), "q", func(context.Context, mq.Message) error { return nil }); !errors.Is(err, want) {
		t.Fatalf("err = %v", err)
	}
}

func TestFromDeliveryFillsDelivery(t *testing.T) {
	m := fromDelivery("q", amqp.Delivery{MessageId: "m-1", Headers: amqp.Table{"x-delivery-count": int64(2)}})
	if m.Delivery.ID != "m-1" || m.Delivery.Attempt != 3 {
		t.Fatalf("Delivery = %+v", m.Delivery)
	}
	if m := fromDelivery("q", amqp.Delivery{Redelivered: true}); m.Delivery.Attempt != 2 {
		t.Fatalf("classic redelivery attempt = %d", m.Delivery.Attempt)
	}
	if m := fromDelivery("q", amqp.Delivery{}); m.Delivery.Attempt != 1 {
		t.Fatalf("first delivery attempt = %d", m.Delivery.Attempt)
	}
}
