package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// orderSession records every offset passed to MarkMessage (the replaceable
// offset-marking interface: sarama.ConsumerGroupSession). No broker involved.
type orderSession struct {
	ctx    context.Context
	mu     sync.Mutex
	marked []int64
}

func (s *orderSession) Claims() map[string][]int32               { return nil }
func (s *orderSession) MemberID() string                         { return "" }
func (s *orderSession) GenerationID() int32                      { return 0 }
func (s *orderSession) MarkOffset(string, int32, int64, string)  {}
func (s *orderSession) Commit()                                  {}
func (s *orderSession) ResetOffset(string, int32, int64, string) {}
func (s *orderSession) Context() context.Context                 { return s.ctx }
func (s *orderSession) MarkMessage(m *sarama.ConsumerMessage, _ string) {
	s.mu.Lock()
	s.marked = append(s.marked, m.Offset)
	s.mu.Unlock()
}
func (s *orderSession) max() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := int64(-1)
	for _, o := range s.marked {
		if o > m {
			m = o
		}
	}
	return m
}

// gateHandler blocks offset `slow` until release is closed; other offsets
// return immediately and are recorded in fast.
type gateHandler struct {
	slow    int64
	release chan struct{}
	fail    bool
	mu      sync.Mutex
	fast    map[int64]bool
}

func (h *gateHandler) HandleMessage(ctx context.Context, m *sarama.ConsumerMessage) error {
	if m.Offset == h.slow {
		select {
		case <-h.release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if h.fail {
			return errors.New("boom")
		}
		return nil
	}
	h.mu.Lock()
	h.fast[m.Offset] = true
	h.mu.Unlock()
	return nil
}

func (h *gateHandler) fastDone(n int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.fast) >= n
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// S-109: with two workers on one partition, offset 10 still running and 11/12
// finished, nothing >= 10 may be marked. Once 10 completes, 12 is marked.
func TestConsumeClaim_concurrentWorkersCommitInOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &orderSession{ctx: ctx}
	h := &gateHandler{slow: 10, release: make(chan struct{}), fast: map[int64]bool{}}
	msgs := make(chan *sarama.ConsumerMessage, 3)
	for _, o := range []int64{10, 11, 12} {
		msgs <- &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: o}
	}
	c := &Consumer{
		config: ConsumerConfig{Concurrency: 2, AllowPartitionConcurrency: true,
			RetryDelay: time.Millisecond, WorkerShutdownTimeout: 2 * time.Second},
		handler: h,
	}
	done := make(chan error, 1)
	go func() { done <- c.ConsumeClaim(sess, &fakeClaim{messages: msgs}) }()

	waitFor(t, func() bool { return h.fastDone(2) }, "offsets 11 and 12 to be handled")
	time.Sleep(20 * time.Millisecond)
	if m := sess.max(); m >= 10 {
		t.Fatalf("marked offset %d while offset 10 was still being processed", m)
	}
	close(h.release)
	waitFor(t, func() bool { return sess.max() == 12 }, "offset 12 to be marked after 10 completed")
	close(msgs)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// If the low offset cannot be handled (DLQ failure), higher completed offsets
// must stay unmarked so the low one is redelivered.
func TestConsumeClaim_lowOffsetFailureBlocksHigherMarks(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &orderSession{ctx: ctx}
	h := &gateHandler{slow: 10, release: make(chan struct{}), fail: true, fast: map[int64]bool{}}
	msgs := make(chan *sarama.ConsumerMessage, 3)
	for _, o := range []int64{10, 11, 12} {
		msgs <- &sarama.ConsumerMessage{Topic: "t", Partition: 0, Offset: o}
	}
	c := &Consumer{
		config: ConsumerConfig{Concurrency: 2, AllowPartitionConcurrency: true, MaxRetries: 0,
			RetryDelay: time.Millisecond, WorkerShutdownTimeout: 2 * time.Second, DLQTopic: "dlq"},
		handler:     h,
		dlqProducer: captureProducerFail{},
	}
	done := make(chan error, 1)
	go func() { done <- c.ConsumeClaim(sess, &fakeClaim{messages: msgs}) }()
	waitFor(t, func() bool { return h.fastDone(2) }, "offsets 11 and 12 to be handled")
	close(h.release)
	if err := <-done; err == nil {
		t.Fatal("ConsumeClaim must fail when offset 10 cannot be dead-lettered")
	}
	if m := sess.max(); m >= 10 {
		t.Fatalf("marked offset %d although offset 10 failed", m)
	}
}

// Gaps in offsets (compaction, transaction markers) must not stall marking.
func TestOffsetTracker_gaps(t *testing.T) {
	sess := &orderSession{ctx: context.Background()}
	tr := newOffsetTracker(sess, 16)
	m := map[int64]*sarama.ConsumerMessage{}
	for _, o := range []int64{3, 7, 8, 20} {
		m[o] = &sarama.ConsumerMessage{Offset: o}
		tr.dispatched(m[o])
	}
	tr.completed(m[8])
	if sess.max() != -1 {
		t.Fatalf("marked %v before 3 completed", sess.marked)
	}
	tr.completed(m[3])
	if sess.max() != 3 {
		t.Fatalf("max=%d want 3", sess.max())
	}
	tr.completed(m[7])
	if sess.max() != 8 {
		t.Fatalf("max=%d want 8", sess.max())
	}
	tr.completed(m[20])
	if sess.max() != 20 {
		t.Fatalf("max=%d want 20", sess.max())
	}
}

// S-109 ③: concurrency inside one partition is opt-in.
func TestConsumerConfig_partitionConcurrencyOptIn(t *testing.T) {
	c := ConsumerConfig{GroupID: "g", Topics: []string{"t"}, Concurrency: 2}
	if err := c.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Concurrency=2 without AllowPartitionConcurrency: err=%v", err)
	}
	c.AllowPartitionConcurrency = true
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}

// One stuck message must not let the unmarked backlog grow without bound.
func TestOffsetTracker_acquireBlocksWhenTheBacklogIsFull(t *testing.T) {
	sess := &orderSession{ctx: context.Background()}
	tr := newOffsetTracker(sess, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	m1, m2 := &sarama.ConsumerMessage{Offset: 1}, &sarama.ConsumerMessage{Offset: 2}
	for _, m := range []*sarama.ConsumerMessage{m1, m2} {
		if !tr.acquire(ctx) {
			t.Fatal("room expected")
		}
		tr.dispatched(m)
	}
	if tr.acquire(ctx) {
		t.Fatal("a third message must wait while the first two are unmarked")
	}
	tr.completed(m1)
	if !tr.acquire(context.Background()) {
		t.Fatal("marking offset 1 must free a slot")
	}
}
