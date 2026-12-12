# go-mq/rabbitmq

Thin, testable RabbitMQ producer and consumer wrapper.

## Install

```bash
go get github.com/andywang2011/go-mq/rabbitmq@latest
```

## Quick start

```go
import (
	"context"
	"fmt"
	"os"

	"github.com/andywang2011/go-mq/rabbitmq"
)

// There is no default broker or credential: set the URL explicitly
// (or Host + User + Password). guest/guest is rejected by Validate.
cfg := rabbitmq.ConfigDefault()
cfg.URL = os.Getenv("AMQP_URL") // e.g. amqps://app:<password>@mq.example.com:5671/

p, err := rabbitmq.NewProducer(context.Background(), cfg)
if err != nil {
	fmt.Println("unavailable")
	return
}
defer p.Close()
fmt.Println("ok")
```

Structured fields (`Host`/`User`/`Password`) need `TLS: true` (amqps, TLS 1.2+) or an explicit
`AllowInsecure: true`; a password over plaintext `amqp://` is rejected by `Validate`.

Delivery semantics: Publish returns nil only after the broker confirmed the message (publisher confirms, mandatory=true); an unroutable message returns ErrUnroutable and a nack returns ErrPublishNacked. DisablePublisherConfirms switches to at-most-once.

**Failed messages.** Use quorum queues with a dead-letter exchange. `EnsureQueue` declares them from `Config.QueueArgs`:

```go
cfg.QueueArgs = amqp.Table{"x-queue-type": "quorum", "x-dead-letter-exchange": "orders.dlx"}
```

A failed message is requeued until `MaxRedelivery` (default 5). Classic queues report no delivery
count, so there a redelivered message is rejected without requeue. **Without a dead-letter exchange
a rejected message is discarded.** `UnlimitedRedelivery` restores endless requeueing.

## Examples

```bash
export AMQP_URL='amqps://app:<password>@mq.example.com:5671/'  # guest/guest is rejected
cd go-rabbitmq/examples/producer && go run .
cd go-rabbitmq/examples/consumer && go run .
```

## License

MIT — see [LICENSE](LICENSE).
