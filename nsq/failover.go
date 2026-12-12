package nsq

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// failover publishes to one nsqd of ProducerConfig.Addresses and moves to the
// next when it fails. Connections are made when first needed. A publish retried
// on another node can be delivered twice, which NSQ consumers must tolerate
// anyway.
type failover struct {
	cfg   ProducerConfig
	addrs []string

	mu      sync.Mutex
	current int
	conns   map[int]Producer
	stopped bool
}

func newFailover(cfg ProducerConfig, addrs []string) (*failover, error) {
	f := &failover{cfg: cfg, addrs: addrs, conns: make(map[int]Producer)}
	if err := f.try(func(Producer) error { return nil }); err != nil {
		return nil, err
	}
	return f, nil
}

// node returns the connection of the current address, dialing when needed.
func (f *failover) node() (Producer, int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopped {
		return nil, 0, errors.New("nsq: producer is stopped")
	}
	i := f.current
	if p, ok := f.conns[i]; ok {
		return p, i, nil
	}
	cfg := f.cfg
	cfg.Address = f.addrs[i]
	p, err := connectProducer(cfg)
	if err != nil {
		return nil, i, err
	}
	f.conns[i] = p
	return p, i, nil
}

// try runs publish against each address at most once, starting at the current one.
func (f *failover) try(publish func(Producer) error) error {
	var errs []error
	for range f.addrs {
		p, i, err := f.node()
		if err == nil {
			if err = publish(p); err == nil {
				return nil
			}
		}
		errs = append(errs, fmt.Errorf("%s: %w", f.addrs[i], err))
		f.mu.Lock()
		if f.current == i {
			f.current = (i + 1) % len(f.addrs)
		}
		f.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (f *failover) Publish(topic string, body []byte) error {
	return f.try(func(p Producer) error { return p.Publish(topic, body) })
}

func (f *failover) MultiPublish(topic string, bodies [][]byte) error {
	return f.try(func(p Producer) error { return p.MultiPublish(topic, bodies) })
}

func (f *failover) DeferredPublish(topic string, delay time.Duration, body []byte) error {
	return f.try(func(p Producer) error { return p.DeferredPublish(topic, delay, body) })
}

func (f *failover) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stopped = true
	for _, p := range f.conns {
		p.Stop()
	}
}
