# go-mq/nsq

Thin NSQ producer wrapper (package `nsq`) around [go-nsq](https://github.com/nsqio/go-nsq).

## Install

```bash
go get github.com/andywang2011/go-mq/nsq@latest
```

## Quick start

```go
import (
	"context"
	"fmt"

	"github.com/andywang2011/go-mq/nsq"
)

cfg := nsq.ConfigDefault()
cfg.Address = "127.0.0.1:65530"

p, err := nsq.NewProducer(context.Background(), cfg)
if err != nil {
	fmt.Println("unavailable")
	return
}
defer p.Stop()
fmt.Println("ok")
```

**Failed messages.** Give consumers a `Topology.OnGiveUp` that dead-letters the body. Without it a
message past `MaxAttempts` keeps being retried; `DiscardOnGiveUp` deletes it instead.

## Examples

```bash
export NSQD_ADDR=127.0.0.1:4150
cd go-nsq/examples/producer && go run .
cd go-nsq/examples/consumer && go run .
```

## License

MIT — see [LICENSE](../LICENSE).
