package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type alwaysFail struct{}

func (alwaysFail) HandleMessage(context.Context, *sarama.ConsumerMessage) error {
	return errors.New("boom")
}

// S-069: without a DLQ a failed message must stay uncommitted.
func TestConsumeClaim_noDLQ_keepsFailedMessage(t *testing.T) {
	msgs := make(chan *sarama.ConsumerMessage, 2)
	msgs <- &sarama.ConsumerMessage{Topic: "t", Offset: 10}
	msgs <- &sarama.ConsumerMessage{Topic: "t", Offset: 11}
	sess := &ctxFakeSession{ctx: context.Background()}
	c := &Consumer{handler: alwaysFail{}, config: ConsumerConfig{RetryDelay: time.Millisecond, WorkerShutdownTimeout: time.Second}}

	err := c.ConsumeClaim(sess, &fakeClaim{messages: msgs})
	if err == nil {
		t.Fatal("expected the claim to fail")
	}
	if sess.marked != 0 {
		t.Fatalf("marked %d offsets", sess.marked)
	}
}

// S-069: dropping is possible only by explicit opt-in.
func TestProcessMessage_noDLQ_dropOptIn(t *testing.T) {
	sess := &ctxFakeSession{ctx: context.Background()}
	c := &Consumer{handler: alwaysFail{}, config: ConsumerConfig{DropPoisonWithoutDLQ: true}}
	if err := c.processMessage(context.Background(), sess, &sarama.ConsumerMessage{Topic: "t"}); err != nil {
		t.Fatal(err)
	}
	if sess.marked != 1 {
		t.Fatalf("marked=%d", sess.marked)
	}
}
