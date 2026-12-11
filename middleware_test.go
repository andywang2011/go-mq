package mq_test

import (
	"context"
	"errors"
	"testing"

	"github.com/andywang2011/go-mq"
)

func TestRecoverConvertsPanic(t *testing.T) {
	h := mq.Recover(func(context.Context, mq.Message) error {
		panic("boom")
	})
	err := h(context.Background(), mq.Message{Topic: "t"})
	if err == nil {
		t.Fatal("expected error from panic")
	}
	if got := err.Error(); got == "" {
		t.Fatal("expected non-empty error message")
	}
}

func TestRecoverPassesThrough(t *testing.T) {
	want := errors.New("handler failed")
	h := mq.Recover(func(context.Context, mq.Message) error {
		return want
	})
	err := h(context.Background(), mq.Message{})
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}

func TestChainOrder(t *testing.T) {
	var order []string
	mw := func(name string) mq.Middleware {
		return func(next mq.Handler) mq.Handler {
			return func(ctx context.Context, msg mq.Message) error {
				order = append(order, name+"-before")
				err := next(ctx, msg)
				order = append(order, name+"-after")
				return err
			}
		}
	}
	h := mq.Chain(func(context.Context, mq.Message) error {
		order = append(order, "handler")
		return nil
	}, mw("a"), mw("b"))
	if err := h(context.Background(), mq.Message{}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a-before", "b-before", "handler", "b-after", "a-after"}
	if len(order) != len(want) {
		t.Fatalf("order=%v want=%v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order=%v want=%v", order, want)
		}
	}
}

func TestChainNilHandler(t *testing.T) {
	h := mq.Chain(nil, mq.Recover)
	if h == nil {
		t.Fatal("Chain(nil) must return a non-nil handler that fails")
	}
	if err := h(context.Background(), mq.Message{}); !errors.Is(err, mq.ErrNilHandler) {
		t.Fatalf("want ErrNilHandler, got %v", err)
	}
	if err := mq.Chain(nil)(context.Background(), mq.Message{}); !errors.Is(err, mq.ErrNilHandler) {
		t.Fatalf("Chain(nil) without middleware: want ErrNilHandler, got %v", err)
	}
}
