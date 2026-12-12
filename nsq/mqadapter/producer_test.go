package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/nsq"
)

type fakeNSQPublisher struct {
	topic string
	body  []byte
	err   error
	stop  bool
}

func (f *fakeNSQPublisher) Publish(topic string, body []byte) error {
	f.topic = topic
	f.body = body
	return f.err
}

func (f *fakeNSQPublisher) DeferredPublish(string, time.Duration, []byte) error { return nil }
func (f *fakeNSQPublisher) MultiPublish(string, [][]byte) error                 { return nil }
func (f *fakeNSQPublisher) Stop()                                               { f.stop = true }

var _ nsq.Producer = (*fakeNSQPublisher)(nil)

func TestProducerPublish(t *testing.T) {
	t.Parallel()
	fake := &fakeNSQPublisher{}
	p := NewProducer(fake)
	if err := p.Publish(context.Background(), mq.Message{Topic: "t", Body: []byte("b")}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if fake.topic != "t" || string(fake.body) != "b" {
		t.Fatalf("got topic=%q body=%q", fake.topic, fake.body)
	}
	if err := p.Close(); err != nil || !fake.stop {
		t.Fatalf("Close stop=%v err=%v", fake.stop, err)
	}
}

func TestProducerPublishCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p := &Producer{inner: &fakeNSQPublisher{}}
	if err := p.Publish(ctx, mq.Message{Topic: "t"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
}

func TestProducerPublishNil(t *testing.T) {
	t.Parallel()
	var p *Producer
	if err := p.Publish(context.Background(), mq.Message{}); err == nil {
		t.Fatal("expected error")
	}
}

func TestNewProducerNil(t *testing.T) {
	t.Parallel()
	if NewProducer(nil) != nil {
		t.Fatal("expected nil")
	}
}
