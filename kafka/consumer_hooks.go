package kafka

import (
	"context"

	"github.com/IBM/sarama"
)

// ConsumerHooks optional callbacks for observability (logging, metrics).
// Nil funcs are skipped.
type ConsumerHooks struct {
	// OnHandlerError is called when the handler returns an error; attempt starts at 1.
	OnHandlerError func(ctx context.Context, msg *sarama.ConsumerMessage, err error, attempt int)
	// OnPoison is called when MaxRetries is exceeded, before the message is
	// dead-lettered, dropped or left uncommitted. Nil logs a warning with slog.
	OnPoison func(ctx context.Context, msg *sarama.ConsumerMessage, err error)
	// OnDLQFailed is called when publishing to the DLQ topic fails; the offset is not committed and the claim ends so the message is redelivered.
	OnDLQFailed func(ctx context.Context, msg *sarama.ConsumerMessage, dlqErr error)
	// OnGroupError is called for errors from ConsumerGroup.Errors() (rebalance, network, etc.).
	OnGroupError func(ctx context.Context, err error)
	// OnWorkerShutdownTimeout is called when workers do not finish within WorkerShutdownTimeout after claim ends.
	OnWorkerShutdownTimeout func(ctx context.Context)
}
