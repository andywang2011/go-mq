package nsq

import (
	"errors"
	"testing"
	"time"

	nsqio "github.com/nsqio/go-nsq"
)

type countingHandler struct {
	calls  int
	failed int
}

func (h *countingHandler) HandleMessage(*nsqio.Message) error {
	h.calls++
	return errors.New("boom")
}
func (h *countingHandler) LogFailedMessage(*nsqio.Message) { h.failed++ }

func attempt(n uint16) *nsqio.Message {
	m := nsqio.NewMessage(nsqio.MessageID{}, []byte("body"))
	m.Attempts = n
	return m
}

// S-112: a message is only finished past MaxAttempts if someone took it over.
func TestGiveUp(t *testing.T) {
	over := attempt(3)

	// Nothing configured: keep retrying through the handler, never finish.
	h := &countingHandler{}
	if err := withGiveUp(Topology{MaxAttempts: 2}, h).HandleMessage(over); err == nil || h.calls != 1 {
		t.Fatalf("keep: err=%v calls=%d", err, h.calls)
	}

	// OnGiveUp receives the body; success finishes, failure requeues.
	var got string
	h = &countingHandler{}
	topo := Topology{MaxAttempts: 2, OnGiveUp: func(m *nsqio.Message) error { got = string(m.Body); return nil }}
	if err := withGiveUp(topo, h).HandleMessage(over); err != nil || got != "body" || h.calls != 0 {
		t.Fatalf("giveup: err=%v got=%q calls=%d", err, got, h.calls)
	}
	topo.OnGiveUp = func(*nsqio.Message) error { return errors.New("dlq down") }
	if err := withGiveUp(topo, h).HandleMessage(over); err == nil {
		t.Fatal("a failed OnGiveUp must not finish the message")
	}

	// Explicit discard.
	h = &countingHandler{}
	if err := withGiveUp(Topology{MaxAttempts: 2, DiscardOnGiveUp: true}, h).HandleMessage(over); err != nil || h.calls != 0 || h.failed != 1 {
		t.Fatalf("discard: err=%v calls=%d failed=%d", err, h.calls, h.failed)
	}

	// Within the limit the handler runs as usual.
	h = &countingHandler{}
	_ = withGiveUp(topo, h).HandleMessage(attempt(2))
	if h.calls != 1 {
		t.Fatalf("calls=%d", h.calls)
	}
}

func TestApplyConsumerConfig_keepsBackoffAndRequeues(t *testing.T) {
	topo := &Topology{Topic: "t", Channel: "c", RequeueDelay: time.Millisecond}
	if err := topo.Validate(); err != nil {
		t.Fatal(err)
	}
	if topo.RequeueDelay != time.Second {
		t.Fatalf("RequeueDelay=%v", topo.RequeueDelay)
	}
	c := applyConsumerConfig(topo, ConsumerConfig{})
	if c.MaxBackoffDuration == 0 {
		t.Fatal("backoff disabled")
	}
	if c.MaxAttempts != 0 {
		t.Fatalf("upstream would finish messages itself: MaxAttempts=%d", c.MaxAttempts)
	}
	if applyConsumerConfig(topo, ConsumerConfig{DisableBackoff: true}).MaxBackoffDuration != 0 {
		t.Fatal("DisableBackoff ignored")
	}
}
