package kafka

import "errors"

var (
	// ErrProducerClosed is returned when SendMessage is called after Close or during shutdown.
	ErrProducerClosed = errors.New("kafka: producer closed")

	// ErrInvalidConfig indicates validation failed on Config, ProducerConfig, or ConsumerConfig.
	ErrInvalidConfig = errors.New("kafka: invalid config")

	// ErrPoisonMessage ends a claim when a message failed all attempts and there
	// is no DLQ to take it; see ConsumerConfig.DropPoisonWithoutDLQ.
	ErrPoisonMessage = errors.New("kafka: message failed all attempts and no DLQ is configured")

	// ErrWorkerShutdownTimeout is returned by ConsumeClaim when workers are still
	// running after ConsumerConfig.WorkerShutdownTimeout. Go cannot stop a
	// goroutine from outside: those handlers keep running until they return, so
	// handlers must honour their context.
	ErrWorkerShutdownTimeout = errors.New("kafka: workers did not stop within WorkerShutdownTimeout")

	// ErrHandlerNil is returned when NewConsumer is called with a nil handler.
	ErrHandlerNil = errors.New("kafka: handler is nil")

	// ErrMetadataSet is returned when AsyncProducer.SendMessage is called with non-nil ProducerMessage.Metadata.
	ErrMetadataSet = errors.New("kafka: ProducerMessage.Metadata is reserved by AsyncProducer")
)
