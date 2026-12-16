// Command inmemory shows how a producer and a consumer are written against the
// broker-agnostic mq interfaces, so business code never names Kafka, NSQ or
// RabbitMQ. Swapping brokers means swapping the constructor in main, nothing
// else.
//
// The broker here is an in-process channel, which is also exactly how a
// business handler is unit tested without a broker running:
//
//	go run ./inmemory
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	mq "github.com/andywang2011/go-mq"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	broker := newMemBroker()
	defer broker.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// The handler is the business code. It takes only mq.Message, so it has
	// no broker dependency and is directly unit testable.
	handler := func(ctx context.Context, msg mq.Message) error {
		if len(msg.Body) == 0 {
			return errors.New("empty body")
		}
		if string(msg.Body) == "panic" {
			// A bug in business code. Recover turns it into an error so the
			// consumer keeps running instead of taking the process down.
			panic("handler blew up")
		}
		fmt.Printf("  handled key=%s body=%s trace=%s schema=%d\n",
			msg.Key, msg.Body, msg.Headers[mq.HeaderTraceID], msg.SchemaVersion)
		return nil
	}

	// Chain's first middleware is the outermost, so logFailures sits outside
	// Recover and therefore observes the error Recover produced from a panic.
	// Ordering them the other way round would let the panic unwind past the
	// logger before it became an error.
	wrapped := mq.Chain(handler, logFailures, mq.Recover)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Run blocks until ctx is done. A real deployment runs this as its
		// own process, with the lifecycle owned by the caller.
		err := broker.Run(ctx, "orders", wrapped)
		// Run returns the context error on shutdown; that is not a failure.
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			log.Printf("consumer stopped: %v", err)
		}
	}()

	fmt.Println("publishing three messages, the third one panics:")
	for _, m := range []mq.Message{
		{Topic: "orders", Key: "order-1", Body: []byte(`{"id":1}`), SchemaVersion: 1,
			Headers: mq.Header{mq.HeaderTraceID: "trace-aaa"}},
		{Topic: "orders", Key: "order-2", Body: []byte(`{"id":2}`), SchemaVersion: 1,
			Headers: mq.Header{mq.HeaderTraceID: "trace-bbb"}},
		{Topic: "orders", Key: "boom", Body: []byte(`panic`), SchemaVersion: 1,
			Headers: mq.Header{mq.HeaderTraceID: "trace-ccc"}},
	} {
		if err := broker.Publish(ctx, m); err != nil {
			return fmt.Errorf("publish: %w", err)
		}
	}

	time.Sleep(300 * time.Millisecond)
	cancel()
	wg.Wait()
	fmt.Println("consumer shut down cleanly")
	return nil
}

// logFailures reports a handler error without swallowing it, so the adapter
// can still decide to retry or route to a dead-letter queue.
func logFailures(next mq.Handler) mq.Handler {
	return func(ctx context.Context, msg mq.Message) error {
		err := next(ctx, msg)
		if err != nil {
			fmt.Printf("  handler failed key=%s: %v (adapter decides retry or DLQ)\n", msg.Key, err)
		}
		return err
	}
}

// memBroker is a minimal in-process mq.Producer and mq.Consumer. It is not a
// broker: it exists so the example, and a business test suite, can run without
// one.
type memBroker struct {
	mu     sync.Mutex
	chans  map[string]chan mq.Message
	closed bool
}

func newMemBroker() *memBroker {
	return &memBroker{chans: make(map[string]chan mq.Message)}
}

func (b *memBroker) topic(name string) chan mq.Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.chans[name] == nil {
		b.chans[name] = make(chan mq.Message, 64)
	}
	return b.chans[name]
}

func (b *memBroker) Publish(ctx context.Context, msg mq.Message) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case b.topic(msg.Topic) <- msg:
		return nil
	}
}

func (b *memBroker) Run(ctx context.Context, topic string, h mq.Handler) error {
	ch := b.topic(topic)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-ch:
			// The adapter decides what a handler error means. A real one
			// would retry with backoff, then route to a dead-letter queue.
			_ = h(ctx, msg)
		}
	}
}

func (b *memBroker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

var _ mq.Producer = (*memBroker)(nil)
var _ mq.Consumer = (*memBroker)(nil)
