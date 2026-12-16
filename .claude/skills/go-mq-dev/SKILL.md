---
name: go-mq-dev
description: >-
  Modify, extend, or fix the go-mq repository: the broker-agnostic mq interfaces
  and the nested kafka, nsq and rabbitmq driver modules. Use when the user asks
  to change go-mq itself (config knobs, retry/DLQ/redelivery behavior, adapters)
  or a defect is found while using it. Not for writing demo-script consumers.
---

# Working on the go-mq repository

[CLAUDE.md](../../../CLAUDE.md) is the single source of truth; the
contributor rules are in [CONTRIBUTING.md](../../../CONTRIBUTING.md).

## Hard rules

- The root module must not import a driver, and the drivers do not depend on each other.
- `New*` returns an interface. Never Start automatically from `init` or `New`: the lifecycle belongs to the caller's process.
- No viper, no environment reads, no Fatal, no singletons. The caller injects Config. TLS first.
- Retry, DLQ and redelivery semantics are a behaviour contract; a change is breaking → CHANGELOG plus a major version.
- Ask the maintainer to tag, root first and drivers after; do not touch the application side's `go.mod`.

## Procedure

1. Read the relevant module's `doc.go` and `go doc ./<driver>`.
2. Implement, with tests following the `mock_test.go` pattern.
3. Keep `doc.go`, `example_test.go` and `CHANGELOG.md` in step.
4. Run `go build ./... && go test -race ./...` in each of the four modules.
5. List what the demo-* side needs to follow up on.
