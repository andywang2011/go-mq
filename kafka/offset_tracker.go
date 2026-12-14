package kafka

import (
	"context"
	"sync"

	"github.com/IBM/sarama"
)

// offsetTracker marks offsets of one partition claim strictly in order.
//
// Sarama's MarkMessage only ever raises the committed offset, so marking a
// later message while an earlier one is still being handled would commit past
// it; if the process then stops, the earlier message is never redelivered
// (S-109). The tracker records messages in dispatch (offset) order and marks
// only the newest message whose predecessors have all completed. Gaps in
// offsets (compaction, transaction markers) do not matter: only dispatched
// messages are tracked.
type offsetTracker struct {
	sess sarama.ConsumerGroupSession

	mu    sync.Mutex
	queue []*trackedMsg // dispatched, not yet marked, in dispatch order
	byMsg map[*sarama.ConsumerMessage]*trackedMsg
	// stopped is set when the claim gave up on its workers.
	stopped bool
	// slots bounds the dispatched-but-unmarked messages. One stuck message holds
	// back the commit of everything after it, and without a bound the queue would
	// grow with every message the other workers finish meanwhile.
	slots chan struct{}
}

type trackedMsg struct {
	msg  *sarama.ConsumerMessage
	done bool
}

func newOffsetTracker(sess sarama.ConsumerGroupSession, backlog int) *offsetTracker {
	if backlog < 1 {
		backlog = 1
	}
	return &offsetTracker{sess: sess, byMsg: map[*sarama.ConsumerMessage]*trackedMsg{}, slots: make(chan struct{}, backlog)}
}

// acquire waits for room for one more unmarked message; it reports false when
// ctx ended first.
func (t *offsetTracker) acquire(ctx context.Context) bool {
	select {
	case t.slots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

// dispatched registers msg before it is handed to a worker. Must be called in
// the order messages arrive from the claim.
func (t *offsetTracker) dispatched(msg *sarama.ConsumerMessage) {
	t.mu.Lock()
	tm := &trackedMsg{msg: msg}
	t.queue = append(t.queue, tm)
	t.byMsg[msg] = tm
	t.mu.Unlock()
}

// stop ends marking. No offset is marked once it has returned.
func (t *offsetTracker) stop() {
	t.mu.Lock()
	t.stopped = true
	t.mu.Unlock()
}

// completed records that msg was handled (or dead-lettered) and marks the
// longest finished prefix.
func (t *offsetTracker) completed(msg *sarama.ConsumerMessage) {
	t.mu.Lock()
	defer t.mu.Unlock()
	tm, ok := t.byMsg[msg]
	if !ok || t.stopped {
		return
	}
	tm.done = true
	var last *sarama.ConsumerMessage
	i := 0
	for ; i < len(t.queue) && t.queue[i].done; i++ {
		last = t.queue[i].msg
		delete(t.byMsg, t.queue[i].msg)
	}
	if last == nil {
		return
	}
	t.queue = append(t.queue[:0], t.queue[i:]...)
	for ; i > 0; i-- {
		select {
		case <-t.slots:
		default:
		}
	}
	t.sess.MarkMessage(last, "")
}
