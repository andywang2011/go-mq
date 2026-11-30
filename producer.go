package mq

import "context"

// Producer publishes messages to a message broker.
//
// Implementations must honour ctx before the message is handed to the broker
// and document whether Publish is safe for concurrent use.
type Producer interface {
	// Publish sends msg to the broker.
	Publish(ctx context.Context, msg Message) error
	// Close releases producer resources.
	Close() error
}
