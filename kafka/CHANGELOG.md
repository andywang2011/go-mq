# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-15

### Changed

- `github.com/IBM/sarama` v1.61.1 → v1.62.0; `github.com/xdg-go/scram` v1.4.0 → v1.4.1; indirect `klauspost/compress` v1.21.0, `golang.org/x/*` latest.

## [0.2.0] - 2026-12-14

### Changed (behaviour)

- **Poison messages no longer end the claim.** A message that fails `MaxRetries` with no DLQ was returned as `ErrPoisonMessage`; Sarama then cancelled the whole session and rebalanced every partition of the group, again and again. The message is now retried in place every `ConsumeRetryDelay` (blocking only its partition) until it succeeds, the context ends, or `DropPoisonWithoutDLQ` / a DLQ takes it. `ErrPoisonMessage` is removed.
- **Default partitioner is the Java-compatible murmur2** (`ProducerConfig.Partitioner = "reference"`), so keys land on the same partition as other producers. Set `"hash"` for the previous FNV-1a. Existing keyed topics get a different key-to-partition mapping on upgrade.
- Unmarked offsets are bounded (64 per worker): a stuck message no longer lets the backlog grow without limit.

### Fixed

- DLQ records keep the original message's headers.

### Security

- `Config.String`, `GoString` and `LogValue` mask `SASLPassword` and `TLSKey`.

### Added

- SASL `SCRAM-SHA-256` (`SASLMechanismSCRAMSHA256`), which managed Kafka services often offer instead of SHA-512.

## [0.1.1] - 2026-12-12

### Changed

- The `go` directive is now 1.27.5 (fixes GO-2026-7038 and GO-2026-7052 in the standard library).

## [0.3.0] - 2026-12-11

### Fixed

- `AsyncProducer.Close` racing with `SendMessage` could panic on the WaitGroup (P2 B2).
- Retry delays have up to 20% jitter (P2 B6). Group errors are logged with `slog` when no `OnGroupError` hook is set (P2 B53).

### Changed (mqadapter)

- `mqadapter` carries `mq.Message.SchemaVersion` in the `X-Schema-Version` header; `mqadapter.ErrNilHandler` is now `mq.ErrNilHandler`. Needs a `go-mq` release newer than v0.1.0.

### Documentation

- `ErrWorkerShutdownTimeout`: timed-out handlers cannot be stopped from outside and keep running until they return.

### Changed

- S-069: **Behaviour change:** without a DLQ, a message that still fails after `MaxRetries` is no
  longer committed. The claim ends with `ErrPoisonMessage` after `ConsumeRetryDelay` and the message
  is redelivered, so the partition does not advance until it succeeds. Configure a DLQ, or set the
  new `ConsumerConfig.DropPoisonWithoutDLQ` to get the old discard behaviour. With no `OnPoison`
  hook a warning is logged through `log/slog`.

- S-109: **Behaviour change / breaking config:** `ConsumerConfig.Validate` rejects `Concurrency > 1`
  unless the new `AllowPartitionConcurrency` is set (more than one worker per partition gives up
  per-key order). `ConsumeClaim` also clamps to 1 workers when the field is not set. The consumer
  example uses `Concurrency: 1`.

- S-078: producers now default to `sarama.NewHashPartitioner`, so messages with the same key go to
  the same partition (was `NewRandomPartitioner`, which ignored the key). Messages without a key are
  still spread randomly. **Behaviour change:** keyed messages move to key-determined partitions.

### Fixed

- S-070: when workers do not stop within `WorkerShutdownTimeout`, `ConsumeClaim` returns
  `ErrWorkerShutdownTimeout` (joined with the handler failure, if any) instead of nil, and
  stragglers can no longer mark offsets. A handler error that arrives after the claim context was
  cancelled leaves the message uncommitted (it used to be dead-lettered or discarded).
  `Consumer.Return.Errors` is now on, so claim errors reach `Hooks.OnGroupError`.

- S-109: offsets of a partition are now marked strictly in order. With several workers per
  partition, a later message that finished first could raise the committed offset past an earlier
  message that was still running; after a crash or rebalance that earlier message was never
  redelivered. Now a message is marked only when all earlier messages of the partition have been
  handled or dead-lettered.

- S-077: `mqadapter.Consumer.Run` returns `ErrNilHandler` for a nil handler without calling the
  factory (previously the bridge acknowledged every message).

### Security

- Minimum Go version is now 1.27.4 (GO-2026-6859, `net/http` `MaxBytesReader` crash).
- S-075: `Config.Validate` now rejects `SASLEnable` without `TLSEnable` (SASL PLAIN would send the
  password in clear text) and rejects an empty `SASLUser` or `SASLPassword`.
- S-075: new `Config.SASLMechanism` (`SASLMechanismPlain` default, or `SASLMechanismSCRAMSHA512`)
  backed by `github.com/xdg-go/scram` (new direct dependency). SCRAM-SHA-512 requires TLS too.

## [0.2.2] - 2026-11-30

### Added

- `mqadapter` package: adapts `Producer`/`GroupConsumer` to `go-mq` (`Publish`→`SendMessage`, `Run`→`Start`) with `mq.Recover` on handlers.

### Fixed

- Consumer worker goroutines recover panics from `HandleMessage` and fail the claim without advancing offsets.

## [0.2.0] - 2026-11-07

### Breaking

- See repository diff for API changes in this release (secure defaults, renamed packages where applicable, context-aware constructors).

### Security

- Hardened defaults: TLS, timeouts, body limits, PII redaction where logging applies.

### Fixed

- Bug fixes from the v0.2.0 hardening pass.

### Changed

- CI uses go-version-file; added race, staticcheck, govulncheck, golangci-lint (gosec).

### Changed

- **Breaking:** `Producer.SendMessage` now takes a `context.Context` first.
- **Breaking:** `NewSyncProducer`, `NewAsyncProducer`, `NewProducer`, `NewConsumer`, and `NewConsumerWithDLQ` take a `context.Context` first; bootstrap retries, backoff, and consume retry delay stop on cancellation.
- A failed DLQ publish no longer commits the offset; the claim ends with an error so the message is redelivered.
- `pumpGroupErrors` is tracked with a `WaitGroup` and `Start` waits for it; `Start` returns when the group is closed.
- TLS is enabled with `TLSEnable` and a CA only; cert and key must be set together.
- `Close` is idempotent via `sync.Once` (sync producer wrapper and consumer).

## [0.1.0] - 2026-11-07

### Added

- `Producer` interface with `NewSyncProducer` and `NewAsyncProducer`
- `ProducerConfig` for acks, compression, buffering, idempotent mode
- `ConsumerConfig` with concurrency, retries, DLQ, rebalance strategy, initial offset
- `ConsumerHooks` for handler errors, poison messages, DLQ failures
- Structured DLQ payload (`DLQEnvelope`)
- Bootstrap retry when creating consumer groups
- English README, examples, and package documentation

### Changed

- Single `applyConnection` for SASL/TLS across producers and consumers
- TLS enabled only when full cert material is present

### Breaking

- `NewProducer(cfg)` deprecated; use `NewSyncProducer(cfg, ProducerConfigDefault())`
- `NewAsyncProducer` and `NewSyncProducer` require `ProducerConfig` as second argument
