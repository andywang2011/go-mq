package nsq

import "errors"

var (
	// ErrInvalidConfig indicates configuration validation failed.
	ErrInvalidConfig = errors.New("nsq: invalid config")

	// ErrHandlerNil is returned when NewConsumer is called with a nil handler.
	ErrHandlerNil = errors.New("nsq: handler is nil")
)
