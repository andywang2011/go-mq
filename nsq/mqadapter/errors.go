package mqadapter

import (
	"errors"

	mq "github.com/andywang2011/go-mq"
)

// ErrNilHandler is returned by Consumer.Run when the mq.Handler is nil. It is
// mq.ErrNilHandler, so callers match one value for every adapter.
var ErrNilHandler = mq.ErrNilHandler

// ErrUnsupported is returned when an mq.Message uses a field NSQ cannot carry
// (Key, Headers, SchemaVersion). The adapter fails instead of silently dropping it.
var ErrUnsupported = errors.New("nsq mqadapter: unsupported message field")
