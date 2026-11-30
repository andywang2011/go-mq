# go-mq

Broker-agnostic message queue interfaces and handler middleware for Go.

## Install

```bash
go get github.com/andywang2011/go-mq@v0.1.0
```

## Quick start

```go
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
```

## Examples

```bash
go test -run Example ./...
```

Broker adapters live outside this module:

- `github.com/andywang2011/go-kafka/mqadapter`
- `github.com/andywang2011/go-rabbitmq/mqadapter`
- `github.com/andywang2011/go-nsq/mqadapter`

Each wraps the broker SDK behind `mq.Producer` / `mq.Consumer` and applies `mq.Recover` on consume handlers.

## License

MIT — see [LICENSE](LICENSE).
