package mqadapter

import (
	"context"
	"errors"
	"testing"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/rabbitmq"
	amqp "github.com/rabbitmq/amqp091-go"
)

type fakeRabbitPublisher struct {
	exchange   string
	routingKey string
	body       []byte
	msg        amqp.Publishing
	err        error
}

func (f *fakeRabbitPublisher) Publish(_ context.Context, exchange, routingKey string, body []byte, opts ...rabbitmq.PublishOption) error {
	f.exchange = exchange
	f.routingKey = routingKey
	f.body = body
	f.msg = amqp.Publishing{Body: body}
	for _, o := range opts {
		o(&f.msg)
	}
	return f.err
}

func (f *fakeRabbitPublisher) Close() error { return nil }

func TestProducerPublish(t *testing.T) {
	t.Parallel()
	fake := &fakeRabbitPublisher{}
	p := &Producer{inner: fake, exchange: "ex"}
	err := p.Publish(context.Background(), mq.Message{
		Topic:   "rk",
		Key:     "mid",
		Body:    []byte("hi"),
		Headers: mq.Header{mq.HeaderTraceID: "t1"},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if fake.exchange != "ex" || fake.routingKey != "rk" || string(fake.body) != "hi" {
		t.Fatalf("unexpected publish: %+v", fake)
	}
	if fake.msg.MessageId != "mid" {
		t.Fatalf("MessageId = %q", fake.msg.MessageId)
	}
	if fake.msg.Headers[mq.HeaderTraceID] != "t1" {
		t.Fatalf("headers = %+v", fake.msg.Headers)
	}
}

func TestProducerPublishNil(t *testing.T) {
	t.Parallel()
	var p *Producer
	if err := p.Publish(context.Background(), mq.Message{}); err == nil {
		t.Fatal("expected error")
	}
}

func TestProducerPublishError(t *testing.T) {
	t.Parallel()
	want := errors.New("pub fail")
	p := &Producer{inner: &fakeRabbitPublisher{err: want}}
	if err := p.Publish(context.Background(), mq.Message{Topic: "q"}); !errors.Is(err, want) {
		t.Fatalf("err = %v", err)
	}
}

func TestNewProducerNil(t *testing.T) {
	t.Parallel()
	if NewProducer(nil, "ex") != nil {
		t.Fatal("expected nil")
	}
}
