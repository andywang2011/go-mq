package mq_test

import (
	"context"
	"fmt"

	"github.com/andywang2011/go-mq"
)

func ExampleChain() {
	h := mq.Chain(func(_ context.Context, msg mq.Message) error {
		fmt.Println(string(msg.Body))
		return nil
	}, mq.Recover)
	err := h(context.Background(), mq.Message{
		Topic: "demo",
		Body:  []byte("hello"),
		Headers: mq.Header{
			mq.HeaderTraceID: "trace-1",
		},
	})
	fmt.Println(err == nil)
	// Output:
	// hello
	// true
}
