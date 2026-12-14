package rabbitmq

import (
	"context"
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func noop(context.Context, amqp.Delivery) error { return nil }

// S-110: losing the broker is not a clean exit.
func TestConsume_deliveriesClosedReturnsError(t *testing.T) {
	deliveries := make(chan amqp.Delivery)
	close(deliveries)
	c := &consumer{channel: &fakeConsumeChannel{deliveries: deliveries}, cfg: Config{DiscardPoison: true}}
	if err := c.Consume(context.Background(), "q", noop); !errors.Is(err, amqp.ErrClosed) {
		t.Fatalf("err=%v", err)
	}
}

func TestConsume_deliveriesClosedByCloseReturnsNil(t *testing.T) {
	deliveries := make(chan amqp.Delivery)
	c := &consumer{channel: &fakeConsumeChannel{deliveries: deliveries}, cfg: Config{DiscardPoison: true}}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	close(deliveries)
	if err := c.Consume(context.Background(), "q", noop); err != nil {
		t.Fatalf("err=%v", err)
	}
}
