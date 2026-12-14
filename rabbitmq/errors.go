package rabbitmq

import "errors"

var (
	// ErrInvalidConfig indicates configuration validation failed.
	ErrInvalidConfig = errors.New("rabbitmq: invalid config")
	// ErrNotInitialized indicates a producer or consumer was not created.
	ErrNotInitialized = errors.New("rabbitmq: not initialized")
	// ErrNoURL indicates no AMQP URL could be built from config.
	ErrNoURL = errors.New("rabbitmq: no url")
	// ErrPublishNacked indicates the broker did not confirm a published message
	// (basic.nack, or the channel closed before the confirm arrived).
	ErrPublishNacked = errors.New("rabbitmq: publish not confirmed by broker")
	// ErrPoisonPolicy is returned when consuming would silently lose messages: a
	// message that keeps failing is rejected without requeue after MaxRedelivery
	// attempts, and the broker discards it unless the queue has a dead-letter
	// exchange. Declare one (QueueArgs "x-dead-letter-exchange", or
	// Config.DeadLetterConfigured for a broker policy), or opt in with
	// Config.DiscardPoison or Config.UnlimitedRedelivery.
	ErrPoisonPolicy = errors.New("rabbitmq: failed messages would be discarded")
	// ErrUnroutable indicates a mandatory message was returned by the broker
	// because no queue was bound for its exchange and routing key.
	ErrUnroutable = errors.New("rabbitmq: message returned unroutable")
)
