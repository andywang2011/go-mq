# go-mq

Broker-agnostic message queue interfaces and handler middleware for Go.

[![Go Reference](https://pkg.go.dev/badge/github.com/andywang2011/go-mq.svg)](https://pkg.go.dev/github.com/andywang2011/go-mq)
[![test](https://github.com/andywang2011/go-mq/actions/workflows/test.yml/badge.svg)](https://github.com/andywang2011/go-mq/actions/workflows/test.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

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

Each directory under [`examples/`](examples) is a standalone program:

| Example | What it shows |
|---|---|
| [`inmemory/`](examples/inmemory) | a producer and a consumer written against the broker-agnostic interfaces, with Recover turning a panicking handler into an error |

```bash
cd examples && go run ./inmemory
```

`example_test.go` additionally carries the compiled examples that render on pkg.go.dev.

## License

MIT — see [LICENSE](LICENSE).
