# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-16

### Documentation

- English godoc on the exported identifiers this module adds, and the README
  points at files this repository actually ships rather than at the development
  monorepo.

## [0.2.0] - 2026-12-14

### Changed (behaviour)

- `AuthSecret` without TLS is refused by `Validate` (`ErrInvalidConfig`) unless `TLSConfig`/`NSQConfig.TlsV1` is set or `AllowInsecureAuth` is true.
- `NewConsumer` returns `ErrHandlerNil` for a nil handler instead of panicking on the first message.

### Security

- `ProducerConfig` / `ConsumerConfig` gain `TLSConfig` and `AuthSecret`; before, TLS and nsqd authentication could only be set by hand-building an `NSQConfig`, so the secure path was not the easy one. Both are also applied on top of a supplied `NSQConfig`. Plaintext remains the default when `TLSConfig` is nil.
- `String`, `GoString` and `LogValue` on both configs mask `AuthSecret`.

## [0.1.1] - 2026-12-12

### Changed

- The `go` directive is now 1.27.5 (fixes GO-2026-7038 and GO-2026-7052 in the standard library).

## [0.4.0] - 2026-12-11

### Added

- `ProducerConfig.Addresses`: publish to one of several nsqd nodes, moving to the next when it fails.
- `PublishContext`, `MultiPublishContext`, `DeferredPublishContext` and `Client.PublishContext`; the `mqadapter` producer now stops waiting when its context ends.

### Changed (mqadapter)

- **Behaviour change:** `mqadapter` Publish returns `ErrUnsupported` when `SchemaVersion` is set (it was dropped); `mqadapter.ErrNilHandler` is now `mq.ErrNilHandler`. Needs a `go-mq` release newer than v0.1.0.

### Fixed

- S-112: **Behaviour change.** A message past `Topology.MaxAttempts` is no longer deleted. Set
  `Topology.OnGiveUp` to dead-letter it (an error requeues it) or `Topology.DiscardOnGiveUp` to
  delete it; with neither it keeps being retried and a warning is logged. The consumer no longer
  forces `MaxBackoffDuration = 0`, so it slows down while handlers fail
  (`ConsumerConfig.DisableBackoff` restores the old pace). `RequeueDelay` has a 1s floor. These
  apply to consumers built with `NewConsumer`.

### Documented

- S-078: the `mqadapter` documents that NSQ does not carry `Message.Key`, `Headers` or `SchemaVersion`.

### Changed

- S-085: `mqadapter.Producer.Publish` now returns `ErrUnsupported` when `Message.Key` or
  `Message.Headers` is set, instead of silently dropping them. **Behaviour change** for callers that
  set those fields through the adapter.

### Fixed

- S-077: `mqadapter.Consumer.Run` returns `ErrNilHandler` for a nil handler without calling the
  factory (previously the NSQ handler loop panicked).

## [0.3.2] - 2026-11-30

### Added

- `mqadapter` package: adapts `Producer`/`Consumer` to `go-mq` with `mq.Recover` on handlers.

## [0.3.0] - 2026-11-09

### Added

- `Client` process-scoped helper: `NewClient(producer, lookup)`, `Publish` / `MultiPublish` / `DeferredPublish`, `Close`, and `NewConsumer(ctx, *Topology, handler)` using stored lookup config.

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

- **Breaking:** package renamed `gonsq` -> `nsq`; upstream stays imported as `nsqio`.
- **Breaking:** `NewConsumer` and `WrapConsumer` return the new `Consumer` interface instead of `*nsqio.Consumer`.
- Retry helper uses `math/rand/v2` and a stoppable timer instead of `time.After` and a shared `rand.Rand`.
- **Breaking:** `NewProducer`, `NewProducerWithRetry`, and `NewConsumer` take a `context.Context` first; retries stop and late connections are released on cancellation.

## [0.1.0] - 2026-11-07

### Added

- Producer and consumer helpers with startup retry and mock-friendly producer interface.
