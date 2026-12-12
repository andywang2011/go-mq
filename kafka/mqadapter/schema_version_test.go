package mqadapter

import (
	"context"
	"errors"
	"testing"

	"github.com/IBM/sarama"
	mq "github.com/andywang2011/go-mq"
)

type capturePublisher struct{ got *sarama.ProducerMessage }

func (p *capturePublisher) SendMessage(_ context.Context, m *sarama.ProducerMessage) (int32, int64, error) {
	p.got = m
	return 0, 0, nil
}
func (p *capturePublisher) Close() error { return nil }

func TestSchemaVersionRoundTrip(t *testing.T) {
	pub := &capturePublisher{}
	msg := mq.Message{Topic: "t", SchemaVersion: 3, Headers: mq.Header{mq.HeaderSchemaVersion: "1"}}
	if err := (&Producer{inner: pub}).Publish(context.Background(), msg); err != nil {
		t.Fatal(err)
	}
	in := &sarama.ConsumerMessage{Topic: "t"}
	for i := range pub.got.Headers {
		in.Headers = append(in.Headers, &pub.got.Headers[i])
	}
	if len(in.Headers) != 1 {
		t.Fatalf("headers = %d, want the version once", len(in.Headers))
	}
	if got := fromSarama(in).SchemaVersion; got != 3 {
		t.Fatalf("SchemaVersion = %d, want 3", got)
	}
	if msg.Headers[mq.HeaderSchemaVersion] != "1" {
		t.Fatal("Publish must not modify the caller's headers")
	}
}

func TestNilHandlerErrorIsShared(t *testing.T) {
	if !errors.Is(ErrNilHandler, mq.ErrNilHandler) {
		t.Fatal("ErrNilHandler must be mq.ErrNilHandler")
	}
}
