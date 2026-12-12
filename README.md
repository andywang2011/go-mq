# go-mq

Broker-agnostic message queue interfaces and handler middleware for Go.

## Install

```bash
go get github.com/andywang2011/go-mq@latest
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

### Scope: an optional facade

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

### Delivery semantics

go-mq makes **no exactly-once promise**, and the adapters do not give one consistently:

- Kafka: at-least-once on the normal path, but without a DLQ a failed message's offset is still
  committed (so it is effectively at-most-once for that message). Partition order holds only with
  `Key` (hash partitioner).
- RabbitMQ: `Publish` can return success before the broker confirms it; a failed Ack causes redelivery.
  Classic-queue redelivery limits do not work reliably (use quorum queues).
- NSQ: at-least-once within `MaxAttempts`; after that the message is dropped (finished).

**Consumers must be idempotent.** Use a business key (order id, event id) and deduplicate in your
own storage. go-mq does not provide an idempotency helper.

Broker drivers live in nested Go modules of this repository, each with its own `go.mod`, so the
root module `github.com/andywang2011/go-mq` has no broker SDK in its dependency graph. Install only
the one you use:

- `github.com/andywang2011/go-mq/kafka` (IBM Sarama): native API, plus the adapter below
- `github.com/andywang2011/go-mq/rabbitmq` (amqp091-go)
- `github.com/andywang2011/go-mq/nsq` (nsqio/go-nsq)

Adapters that satisfy `mq.Producer` / `mq.Consumer`:

- `github.com/andywang2011/go-mq/kafka/mqadapter`
- `github.com/andywang2011/go-mq/rabbitmq/mqadapter`
- `github.com/andywang2011/go-mq/nsq/mqadapter`

Each wraps the broker SDK behind `mq.Producer` / `mq.Consumer` and applies `mq.Recover` on consume handlers.

## License

MIT — see [LICENSE](LICENSE).
