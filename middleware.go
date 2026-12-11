package mq

import (
	"context"
	"errors"
)

// ErrNilHandler is returned by a handler built from a nil Handler. A nil handler
// must never be treated as "processed successfully".
var ErrNilHandler = errors.New("mq: nil handler")

// Middleware wraps a Handler with cross-cutting behaviour.
type Middleware func(next Handler) Handler

// Chain composes middlewares around h. The first middleware is the outermost.
// A nil h is replaced by a handler that returns ErrNilHandler.
func Chain(h Handler, mws ...Middleware) Handler {
	if h == nil {
		// A nil handler must never turn into a silent success (Kafka would
		// MarkMessage, NSQ would panic). Fail every delivery instead.
		h = func(context.Context, Message) error { return ErrNilHandler }
	}
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] == nil {
			continue
		}
		h = mws[i](h)
	}
	return h
}
