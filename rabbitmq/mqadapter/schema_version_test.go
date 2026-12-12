package mqadapter

import (
	"context"
	"errors"
	"testing"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

type capturePublisher struct{ got amqp.Publishing }

func (p *capturePublisher) Publish(_ context.Context, _, _ string, _ []byte, opts ...rabbitmq.PublishOption) error {
	for _, o := range opts {
		o(&p.got)
	}
	return nil
}
func (p *capturePublisher) Close() error { return nil }

func TestSchemaVersionRoundTrip(t *testing.T) {
	pub := &capturePublisher{}
	if err := (&Producer{inner: pub}).Publish(context.Background(), mq.Message{Topic: "t", SchemaVersion: 3}); err != nil {
		t.Fatal(err)
	}
	if got := fromDelivery("t", amqp.Delivery{Headers: pub.got.Headers}).SchemaVersion; got != 3 {
		t.Fatalf("SchemaVersion = %d, want 3", got)
	}
}

func TestNilHandlerErrorIsShared(t *testing.T) {
	if !errors.Is(ErrNilHandler, mq.ErrNilHandler) {
		t.Fatal("ErrNilHandler must be mq.ErrNilHandler")
	}
}
