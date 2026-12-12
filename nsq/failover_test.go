package nsq

import (
	"context"
	"errors"
	"testing"
	"time"
)

type scripted struct {
	addr    string
	fail    bool
	hang    chan struct{}
	got     []string
	stopped bool
}

func (s *scripted) Publish(topic string, _ []byte) error {
	if s.hang != nil {
		<-s.hang
	}
	if s.fail {
		return errors.New("down")
	}
	s.got = append(s.got, topic)
	return nil
}
func (s *scripted) DeferredPublish(topic string, _ time.Duration, b []byte) error {
	return s.Publish(topic, b)
}
func (s *scripted) MultiPublish(topic string, _ [][]byte) error { return s.Publish(topic, nil) }
func (s *scripted) Stop()                                       { s.stopped = true }

func stubConnect(t *testing.T, nodes map[string]*scripted, unreachable ...string) {
	t.Helper()
	old := connectProducer
	t.Cleanup(func() { connectProducer = old })
	connectProducer = func(cfg ProducerConfig) (Producer, error) {
		for _, a := range unreachable {
			if a == cfg.Address {
				return nil, errors.New("refused")
			}
		}
		return nodes[cfg.Address], nil
	}
}

// C15 / B89: publishing moves to the next nsqd when one fails.
func TestAddressesFailOver(t *testing.T) {
	a, b := &scripted{addr: "a"}, &scripted{addr: "b"}
	stubConnect(t, map[string]*scripted{"a": a, "b": b}, "x")
	p, err := NewProducer(context.Background(), ProducerConfig{Addresses: []string{"x", "a", "b"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish("one", nil); err != nil || len(a.got) != 1 {
		t.Fatalf("first reachable: %v %v", a.got, err)
	}
	a.fail = true
	if err := p.MultiPublish("two", nil); err != nil || len(b.got) != 1 {
		t.Fatalf("failover: %v %v", b.got, err)
	}
	if err := PublishContext(context.Background(), p, "three", nil); err != nil || len(b.got) != 2 {
		t.Fatalf("stays on the healthy node: %v %v", b.got, err)
	}
	b.fail = true
	if err := p.DeferredPublish("four", time.Second, nil); err == nil {
		t.Fatal("every node failing is an error")
	}
	p.Stop()
	if !a.stopped || !b.stopped {
		t.Fatal("every connection is stopped")
	}
}

func TestPublishContextGivesUp(t *testing.T) {
	hang := make(chan struct{})
	defer close(hang)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := PublishContext(ctx, &scripted{hang: hang}, "t", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
	done, stop := context.WithCancel(context.Background())
	stop()
	node := &scripted{}
	if err := NewClient(node, ConsumerConfig{}).PublishContext(done, "t", nil); !errors.Is(err, context.Canceled) || len(node.got) != 0 {
		t.Fatalf("cancelled before sending: %v %v", node.got, err)
	}
}
