# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-15

### Changed

- `github.com/rabbitmq/amqp091-go` v1.16.0 → v1.17.0.

## [0.2.0] - 2026-12-14

### Changed (behaviour)

- **Consuming requires a poison policy.** A message that fails `MaxRedelivery` times is rejected without requeue, which drops it unless the queue has a dead-letter exchange. `Consume` now returns `ErrPoisonPolicy` unless `QueueArgs["x-dead-letter-exchange"]`, `DeadLetterConfigured`, `DiscardPoison` or `UnlimitedRedelivery` is set.
- The producer publishes on `PublishChannels` channels (default 4), so confirms overlap instead of one per round trip. A lost channel or connection is reopened by the next `Publish`; a publish that failed before its frame was written is retried once.
- Without `ErrorHandler`, a failed handler is logged with `slog` and without the error text (queue, exchange, routing key, message id, attempt); it was `log.Printf` of the error.

### Security

- `Config.String`, `GoString` and `LogValue` mask the password, the credentials in `URL` / `URLs` and hide `AMQPConfig` (it can hold SASL credentials), so `%v`, `%+v`, `%#v` and `slog` no longer print them.

### Fixed

- `Config.DSN` now escapes the user name and password. A password such as `p@ss/w:rd` used to produce a URL with a different host or vhost, or one that did not parse. IPv6 hosts are bracketed.
- `ConsumeWithConcurrency(n)` raises the channel prefetch to at least `n`; with the default `PrefetchCount` of 1 the broker never handed out more than one unacknowledged message, so the extra workers sat idle. An explicit larger `PrefetchCount` still wins.

## [0.1.2] - 2026-12-13

### Changed

- README Examples section points at `example_test.go` instead of a missing `examples/` directory. No code change.

## [0.1.1] - 2026-12-12

## [0.3.0] - 2026-12-11

### Fixed

- A failed `Ack`/`Nack` is reported to the error handler instead of being ignored (P2 B53).

### Changed (mqadapter)

- `mqadapter` carries `mq.Message.SchemaVersion` in the `X-Schema-Version` header; `mqadapter.ErrNilHandler` is now `mq.ErrNilHandler`. Needs a `go-mq` release newer than v0.1.0.

### Fixed

- The examples used `guest/guest`, which `Validate` rejects (S-006); they now read `RABBITMQ_USER` / `RABBITMQ_PASSWORD`.

### Changed

- S-110: **Behaviour change.** `Consume` / `ConsumeWithConcurrency` return an error wrapping
  `amqp.ErrClosed` when the delivery channel closes without `ctx` ending or `Close` (they returned
  nil, which looked like a clean exit). The library still does not reconnect.

- S-071: **Behaviour change.** `MaxRedelivery` 0 now means 5, not unlimited. On queues without
  `x-delivery-count` (classic queues) a redelivered message is no longer requeued. Rejected
  messages are **discarded** unless the queue has a dead-letter exchange: configure one before
  upgrading. New `Config.UnlimitedRedelivery` keeps endless requeueing; new `Config.QueueArgs` is
  passed to `EnsureQueue` (quorum type, dead-letter exchange). A handler error while the consumer
  is stopping now requeues the message.

- S-111: **Behaviour change.** `NewProducer` puts the channel in publisher-confirm mode and
  `Publish` waits for the broker's ack: a nack (or a channel closed before the confirm) returns
  `ErrPublishNacked`, `ctx` ending first returns `ctx.Err()`. Messages are published with
  `mandatory=true`; an unroutable message (no bound queue) returns `ErrUnroutable` instead of being
  dropped silently. Publishes on one producer are serialised (one confirm round trip each).
  `NewProducer` fails if the broker refuses confirm mode.
  New `Config.DisablePublisherConfirms` (at-most-once, old behaviour; mandatory is then off) and
  `Config.AllowUnroutable` (mandatory=false). New errors `ErrPublishNacked`, `ErrUnroutable`.

### Fixed

- S-077: `mqadapter.Consumer.Run` returns `ErrNilHandler` for a nil handler without calling the
  factory (previously it relied on a recovered panic and Nacked every delivery).

### Security

- Minimum Go version is now 1.27.4 (GO-2026-6859, `net/http` `MaxBytesReader` crash).
- S-006: `Config.Validate` no longer fills `127.0.0.1` for an empty config, and `DSN`
  no longer injects `guest`/`guest`. Without `URL`/`URLs`, `Host`, `User` and `Password`
  are required, and the `guest`/`guest` pair is rejected (structured fields and URLs).
  `ConfigDefault()` alone is no longer connectable; README Quick start uses an explicit URL.
- S-068: new `Config.TLS` (amqps:// + `tls.Config{MinVersion: TLS1.2, ServerName: Host}`, default port 5671)
  and `Config.AllowInsecure`. `Validate` now fails when a non-empty password would travel over
  plaintext `amqp://` (structured fields or `URL`/`URLs`) unless `AllowInsecure` is set explicitly.

## [0.2.2] - 2026-11-30

### Added

- `mqadapter` package: adapts `Producer`/`Consumer` to `go-mq` with `mq.Recover` on handlers.

### Fixed

- Consumer workers recover panics from handlers and Nack the delivery.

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

- **Breaking:** `NewConn`, `NewConnWithRetry`, `NewProducer`, `NewProducerWithRetry`, `NewConsumer`, and `NewConsumerWithRetry` take a `context.Context` first; retries and backoff stop on cancellation.
- `Config.Validate` now rejects invalid values (negative durations/prefetch/redelivery, bad port, non-amqp URLs) and runs before any connection attempt.
- `Config.Timeout` is the TCP dial and handshake timeout when `DialTimeout` is zero.
- Consumer no longer blocks `Close` when ctx is cancelled while the worker queue is full; the undelivered message is requeued.
- Retry helper uses `time.NewTimer` + `Stop`, `math/rand/v2`, and honours ctx between and during attempts.

### Added

- `Config.MaxRedelivery`: failed messages over the limit are rejected with `requeue=false` so the broker can dead-letter them.

## [0.1.0] - 2026-11-07

### Added

- Producer and consumer interfaces with failover URLs and startup retry.
