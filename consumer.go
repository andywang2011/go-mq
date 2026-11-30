package mq

import "context"

// Handler processes a single consumed message.
type Handler func(ctx context.Context, msg Message) error

// Consumer consumes messages from a topic or queue.
//
// Run blocks until ctx is done or an unrecoverable error occurs. Callers own
// lifecycle: construct via an adapter New*, call Run, then Close on shutdown.
type Consumer interface {
	// Run consumes from topic and invokes h for each message.
	Run(ctx context.Context, topic string, h Handler) error
	// Close stops consumption and releases resources.
	Close() error
}
