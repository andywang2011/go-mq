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

## Scope: an optional facade

`go-mq` is an **optional** facade, not the required way to talk to a broker. The demo apps
(`demo-script`, `demo-app-api`, `demo-admin-api`, ...) use the native `go-kafka`, `go-nsq` and
`go-rabbitmq` APIs and do not import `go-mq`. Use the native API when you need broker features;
use `go-mq` only when you want a small, broker-neutral producer/consumer interface.

`mq.Message` is deliberately small (Topic, Key, Body, Headers, SchemaVersion), so adapters cannot
expose everything:

| Capability | Kafka adapter | RabbitMQ adapter | NSQ adapter |
|---|---|---|---|
| Key | partition key (hash partitioner) | `MessageId` | **rejected** (`ErrUnsupported`) |
| Headers | record headers | AMQP headers | **rejected** (`ErrUnsupported`) |
| Partition / offset | not exposed to the handler | n/a | n/a |
| Exchange | n/a | fixed at construction; `Topic` is the routing key | n/a |
| Delayed publish (`DeferredPublish`) | n/a | not exposed | not exposed |
| Dead-letter queue | native API only | native API only | native API only |
| `SchemaVersion` | not propagated yet | not propagated yet | not carried |

go-mq is not a merger of the three broker libraries and is not planned to replace them.

Broker adapters live outside this module:

- `github.com/andywang2011/go-kafka/mqadapter`
- `github.com/andywang2011/go-rabbitmq/mqadapter`
- `github.com/andywang2011/go-nsq/mqadapter`

Each wraps the broker SDK behind `mq.Producer` / `mq.Consumer` and applies `mq.Recover` on consume handlers.

## License

MIT — see [LICENSE](LICENSE).
