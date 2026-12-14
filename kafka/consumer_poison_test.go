package kafka

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

type alwaysFail struct{}

func (alwaysFail) HandleMessage(context.Context, *sarama.ConsumerMessage) error {
	return errors.New("boom")
}

type countingFail struct{ calls atomic.Int32 }

func (c *countingFail) HandleMessage(context.Context, *sarama.ConsumerMessage) error {
	c.calls.Add(1)
	return errors.New("boom")
}

// S-069: without a DLQ a failed message must stay uncommitted. The handler is
// retried in place; the claim does not end, because Sarama would then cancel the
// whole session and rebalance every partition of the group.
func TestConsumeClaim_noDLQ_keepsFailedMessageAndRetriesInPlace(t *testing.T) {
	msgs := make(chan *sarama.ConsumerMessage, 2)
	msgs <- &sarama.ConsumerMessage{Topic: "t", Offset: 10}
	msgs <- &sarama.ConsumerMessage{Topic: "t", Offset: 11}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	sess := &ctxFakeSession{ctx: ctx}
	h := &countingFail{}
	c := &Consumer{handler: h, config: ConsumerConfig{
		MaxRetries: 1, RetryDelay: time.Millisecond, ConsumeRetryDelay: 5 * time.Millisecond,
		WorkerShutdownTimeout: time.Second,
	}}
	var poison atomic.Int32
	c.config.Hooks.OnPoison = func(context.Context, *sarama.ConsumerMessage, error) { poison.Add(1) }

	start := time.Now()
	err := c.ConsumeClaim(sess, &fakeClaim{messages: msgs})
	if err != nil {
		t.Fatalf("the claim must only end with its session, got %v", err)
	}
	if time.Since(start) < 150*time.Millisecond {
		t.Fatal("the claim ended before its session: a poison message must block in place")
	}
	if sess.marked != 0 {
		t.Fatalf("marked %d offsets", sess.marked)
	}
	if got := h.calls.Load(); got <= 2 {
		t.Fatalf("handler called %d times, want repeated rounds of MaxRetries+1", got)
	}
	if poison.Load() != 1 {
		t.Fatalf("OnPoison called %d times, want once per message", poison.Load())
	}
}

func TestProcessMessage_noDLQ_recoversWhenTheHandlerStartsToWork(t *testing.T) {
	var calls atomic.Int32
	h := handlerFunc(func(context.Context, *sarama.ConsumerMessage) error {
		if calls.Add(1) < 5 {
			return errors.New("not yet")
		}
		return nil
	})
	sess := &ctxFakeSession{ctx: context.Background()}
	c := &Consumer{handler: h, config: ConsumerConfig{MaxRetries: 1, RetryDelay: time.Millisecond, ConsumeRetryDelay: time.Millisecond}}
	if err := c.processMessage(context.Background(), sess, &sarama.ConsumerMessage{Topic: "t"}); err != nil {
		t.Fatal(err)
	}
	if sess.marked != 1 {
		t.Fatalf("marked=%d: the message must be committed once it succeeds", sess.marked)
	}
}

type handlerFunc func(context.Context, *sarama.ConsumerMessage) error

func (f handlerFunc) HandleMessage(ctx context.Context, m *sarama.ConsumerMessage) error {
	return f(ctx, m)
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
