package rabbitmq

import (
	"context"
	"errors"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// S-071: classic queues carry no x-delivery-count, so a redelivered message must
// not be requeued again, and the default must not requeue forever.
func TestShouldRequeue_bounded(t *testing.T) {
	quorum := func(n int64) amqp.Delivery {
		return amqp.Delivery{Redelivered: true, Headers: amqp.Table{"x-delivery-count": n}}
	}
	redelivered := amqp.Delivery{Redelivered: true}
	for _, tc := range []struct {
		name string
		cfg  Config
		d    amqp.Delivery
		want bool
	}{
		{"classic first delivery", Config{MaxRedelivery: 5}, amqp.Delivery{}, true},
		{"classic redelivered", Config{MaxRedelivery: 5}, redelivered, false},
		{"classic redelivered, zero config", Config{}, redelivered, false},
		{"quorum below default", Config{}, quorum(4), true},
		{"quorum at default", Config{}, quorum(5), false},
		{"opt-in unlimited", Config{UnlimitedRedelivery: true}, redelivered, true},
	} {
		c := &consumer{cfg: tc.cfg}
		if got := c.shouldRequeue(tc.d); got != tc.want {
			t.Errorf("%s: requeue=%v want %v", tc.name, got, tc.want)
		}
	}
}

// A handler failing because the consumer is stopping must not discard the message.
func TestConsume_failureDuringShutdownRequeues(t *testing.T) {
	a := newFakeAcker()
	deliveries := make(chan amqp.Delivery, 1)
	deliveries <- amqp.Delivery{Acknowledger: a, Redelivered: true}
	c := &consumer{channel: &fakeConsumeChannel{deliveries: deliveries}, cfg: Config{DiscardPoison: true, ErrorHandler: func(error) {}}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.Consume(ctx, "q", func(context.Context, amqp.Delivery) error {
			cancel()
			return errors.New("interrupted")
		})
	}()
	select {
	case requeue := <-a.nacks:
		if !requeue {
			t.Fatal("message discarded during shutdown")
		}
	case <-time.After(time.Second):
		t.Fatal("no nack")
	}
	<-done
}

type argsChannel struct {
	fakeConsumeChannel
	args amqp.Table
}

func (f *argsChannel) QueueDeclare(_ string, _, _, _, _ bool, args amqp.Table) (amqp.Queue, error) {
	f.args = args
	return amqp.Queue{}, nil
}

func TestEnsureQueue_passesQueueArgs(t *testing.T) {
	ch := &argsChannel{}
	c := &consumer{channel: ch, cfg: Config{QueueArgs: amqp.Table{"x-dead-letter-exchange": "dlx"}}}
	if err := c.EnsureQueue("q"); err != nil {
		t.Fatal(err)
	}
	if ch.args["x-dead-letter-exchange"] != "dlx" {
		t.Fatalf("args=%v", ch.args)
	}
}
