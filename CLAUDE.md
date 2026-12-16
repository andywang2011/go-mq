# go-mq AI development context

> Single source of truth. `AGENTS.md` is a symlink to this file.
> This repository is self-contained: every rule that binds a change to it is in
> this file, in [CONTRIBUTING.md](CONTRIBUTING.md) and in [doc.go](doc.go). The
> monorepo this library is developed in holds a wider authoring standard and a
> module index, but neither is published here and nothing here depends on them.

## Scope

- One repository, four Go modules, merged from the former go-mq, go-kafka, go-nsq and go-rabbitmq (those three repositories are deprecated):

| Module | Path | Notes |
|---|---|---|
| `github.com/andywang2011/go-mq` | root | The broker-agnostic `Producer`, `Consumer`, `Message` and `Middleware`; its `go.mod` carries no broker SDK |
| `.../go-mq/kafka` | `kafka/` | A thin wrapper over IBM Sarama: synchronous and asynchronous Producers, GroupConsumer, DLQ, retry; `kafka/mqadapter` adapts it to the `mq` interfaces |
| `.../go-mq/nsq` | `nsq/` | A thin NSQ wrapper: Producer (with failover), Consumer, retry; `nsq/mqadapter` |
| `.../go-mq/rabbitmq` | `rabbitmq/` | A thin AMQP wrapper: Producer (with confirms), Consumer, a redelivery cap; `rabbitmq/mqadapter` |

- A driver module depends only on the root module, and the drivers do not depend on each other. The root module must not import a driver.
- The nested modules are tagged independently: the root as `vX.Y.Z`, a driver as `kafka/vX.Y.Z` and so on. **The maintainer does the tagging, root first and drivers after.**

## Commands

```bash
# build and test each of the four modules
for d in . kafka nsq rabbitmq; do (cd $d && go build ./... && go test -race ./...); done
go doc ./kafka
```

## Design constraints (each doc.go is the source of truth)

- The caller injects `Config`. No viper, no environment reads, no `log.Fatal`, no package-level singletons.
- `New*` returns an interface and `mock_test.go` provides a fake; every I/O method takes a `context.Context`.
- **Never Start automatically from `init` or `New`**: the lifecycle belongs to the caller's process (the demo-script commands).
- Secure defaults: TLS first; rabbitmq refuses guest/guest; kafka needs an explicit switch for plaintext or skipping verification; nsq enables TLS and auth through `TLSConfig` and `AuthSecret`, and without them the connection is plaintext and acceptable only on a trusted network.
- Every Config must redact through `String`, `GoString` and `LogValue`: passwords, URLs carrying credentials, TLS private keys, and the auth secret.
- Retry, DLQ, redelivery and handler-error semantics are a behaviour contract; a change takes CHANGELOG plus a major version.
- Delivery is not exactly-once, so a consumer must be idempotent (see the README's delivery semantics).

## Rules for changing this library

- A breaking change to the public API goes in that module's CHANGELOG plus a major version; a behaviour change also means asking the maintainer to tag. Do not touch the application side's `go.mod` and do not add a `replace`.
- Each README has exactly four sections (Install / Quick start / Examples / License). The Quick start shows how an application actually calls the library and must contain no test scaffolding (no `httptest`, no fake server, no recorder); `example_test.go` carries the compiled proof, and the two no longer have to match word for word. This applies to the root README and to each driver module's README.
- Tests: construction success and failure, the happy path, retry, DLQ, and an idempotent Close. Integration tests may use testcontainers, but must never depend on a monorepo business application.
- Never commit `cover.out`, `.env` or credentials. Every exported identifier carries English godoc.
- `examples/` is a separate module with a `replace` onto this checkout, and CI builds and vets it. A change to the API used by `examples/inmemory` must update that program in the same commit, or CI fails. Verify with `cd examples && go vet ./... && go run ./inmemory`.

## Document index

[doc.go](doc.go) · [README.md](README.md) · [CHANGELOG.md](CHANGELOG.md) · [kafka/](kafka/) · [nsq/](nsq/) · [rabbitmq/](rabbitmq/)
