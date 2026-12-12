package mqadapter

import (
	"context"
	"errors"
	"testing"

	"github.com/IBM/sarama"
	mq "github.com/andywang2011/go-mq"
)

type fakeKafkaPublisher struct {
	last *sarama.ProducerMessage
	err  error
}

func (f *fakeKafkaPublisher) SendMessage(_ context.Context, msg *sarama.ProducerMessage) (int32, int64, error) {
	f.last = msg
	return 0, 1, f.err
}

func (f *fakeKafkaPublisher) Close() error { return nil }

func TestProducerPublish(t *testing.T) {
	t.Parallel()
	fake := &fakeKafkaPublisher{}
	p := &Producer{inner: fake}
	err := p.Publish(context.Background(), mq.Message{
		Topic:   "orders",
		Key:     "k1",
		Body:    []byte("body"),
		Headers: mq.Header{mq.HeaderTraceID: "t1"},
	})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if fake.last == nil || fake.last.Topic != "orders" {
		t.Fatalf("unexpected message: %+v", fake.last)
	}
	if string(fake.last.Key.(sarama.StringEncoder)) != "k1" {
		t.Fatalf("key = %v", fake.last.Key)
	}
	if string(fake.last.Value.(sarama.ByteEncoder)) != "body" {
		t.Fatalf("body = %v", fake.last.Value)
	}
	if len(fake.last.Headers) != 1 || string(fake.last.Headers[0].Value) != "t1" {
		t.Fatalf("headers = %+v", fake.last.Headers)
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
	want := errors.New("send failed")
	p := &Producer{inner: &fakeKafkaPublisher{err: want}}
	if err := p.Publish(context.Background(), mq.Message{Topic: "t"}); !errors.Is(err, want) {
		t.Fatalf("err = %v", err)
	}
}

func TestNewProducerNil(t *testing.T) {
	t.Parallel()
	if NewProducer(nil) != nil {
		t.Fatal("expected nil")
	}
}
