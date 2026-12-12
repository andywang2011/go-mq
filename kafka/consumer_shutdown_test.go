package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// stuckHandler ignores ctx and returns only when released.
type stuckHandler struct{ started, release, returned chan struct{} }

func (h stuckHandler) HandleMessage(context.Context, *sarama.ConsumerMessage) error {
	close(h.started)
	<-h.release
	defer close(h.returned)
	return nil
}

// S-070: a claim whose workers do not stop is not a success, and a straggler
// must not mark offsets afterwards.
func TestConsumeClaim_workerShutdownTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &ctxFakeSession{ctx: ctx}
	h := stuckHandler{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	msgs := make(chan *sarama.ConsumerMessage, 1)
	msgs <- &sarama.ConsumerMessage{Topic: "t"}
	c := &Consumer{handler: h, config: ConsumerConfig{WorkerShutdownTimeout: 20 * time.Millisecond}}

	done := make(chan error, 1)
	go func() { done <- c.ConsumeClaim(sess, &fakeClaim{messages: msgs}) }()
	<-h.started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, ErrWorkerShutdownTimeout) {
			t.Fatalf("err=%v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("claim did not return")
	}
	close(h.release)
	<-h.returned
	time.Sleep(20 * time.Millisecond) // let the worker finish after the handler
	if sess.marked != 0 {
		t.Fatalf("straggler marked %d offsets", sess.marked)
	}
}

// S-070: an error caused by cancellation is neither dropped nor dead-lettered.
func TestProcessMessage_failureAfterCancelNotCommitted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &ctxFakeSession{ctx: ctx}
	dlq := &recordingDLQ{}
	c := &Consumer{handler: cancellingHandler(cancel), dlqProducer: dlq, config: ConsumerConfig{DLQTopic: "dlq"}}
	if err := c.processMessage(ctx, sess, &sarama.ConsumerMessage{Topic: "t"}); err != nil {
		t.Fatal(err)
	}
	if sess.marked != 0 || dlq.sent != 0 {
		t.Fatalf("marked=%d dlq=%d", sess.marked, dlq.sent)
	}
}

type cancellingHandler context.CancelFunc

func (h cancellingHandler) HandleMessage(ctx context.Context, _ *sarama.ConsumerMessage) error {
	h()
	return context.Canceled
}

func TestBuildConsumerSaramaConfig_reportsClaimErrors(t *testing.T) {
	sc, err := buildConsumerSaramaConfig(Config{Brokers: []string{"127.0.0.1:9092"}}, ConsumerConfig{GroupID: "g", Topics: []string{"t"}})
	if err != nil {
		t.Fatal(err)
	}
	if !sc.Consumer.Return.Errors {
		t.Fatal("claim errors would never reach Hooks.OnGroupError")
	}
}

type recordingDLQ struct{ sent int }

func (p *recordingDLQ) SendMessage(context.Context, *sarama.ProducerMessage) (int32, int64, error) {
	p.sent++
	return 0, 0, nil
}

func (p *recordingDLQ) Close() error { return nil }
