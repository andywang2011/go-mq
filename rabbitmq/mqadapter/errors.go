package mqadapter

import mq "github.com/andywang2011/go-mq"

// ErrNilHandler is returned by Consumer.Run when the mq.Handler is nil. It is
// mq.ErrNilHandler, so callers match one value for every adapter.
var ErrNilHandler = mq.ErrNilHandler
