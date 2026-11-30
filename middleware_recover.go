package mq

import (
	"context"
	"fmt"
)

// Recover returns middleware that converts a panic in next into an error.
func Recover(next Handler) Handler {
	if next == nil {
		return nil
	}
	return func(ctx context.Context, msg Message) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("mq: handler panic: %v", r)
			}
		}()
		return next(ctx, msg)
	}
}
