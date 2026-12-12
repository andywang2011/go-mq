package mqadapter

import (
	"context"
	"errors"
	"testing"

	mq "github.com/andywang2011/go-mq"
)

// S-085: fields NSQ cannot carry must fail loudly, not vanish.
func TestProducerPublishRejectsKey(t *testing.T) {
	t.Parallel()
	fake := &fakeNSQPublisher{}
	p := NewProducer(fake)
	err := p.Publish(context.Background(), mq.Message{Topic: "t", Key: "user-1", Body: []byte("b")})
	if !errors.Is(err, ErrUnsupported) {
		t.Fatalf("want ErrUnsupported, got %v", err)
	}
	if fake.topic != "" {
		t.Fatal("message must not be published when a field would be dropped")
	}
}

func TestProducerPublishRejectsHeaders(t *testing.T) {
	t.Parallel()
	fake := &fakeNSQPublisher{}
	p := NewProducer(fake)
	err := p.Publish(context.Background(), mq.Message{
		Topic: "t", Body: []byte("b"), Headers: mq.Header{mq.HeaderLocale: "zh"},
	})
	if !errors.Is(err, ErrUnsupported) {
		t.Fatalf("want ErrUnsupported, got %v", err)
	}
	if fake.topic != "" {
		t.Fatal("message must not be published when a field would be dropped")
	}
}

func TestProducerPublishEmptyHeadersAllowed(t *testing.T) {
	t.Parallel()
	fake := &fakeNSQPublisher{}
	p := NewProducer(fake)
	if err := p.Publish(context.Background(), mq.Message{Topic: "t", Body: []byte("b"), Headers: mq.Header{}}); err != nil {
		t.Fatalf("empty (non-nil) headers must be fine: %v", err)
	}
	if fake.topic != "t" {
		t.Fatal("not published")
	}
}
