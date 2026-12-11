# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Documentation

- Adapters now propagate `Message.SchemaVersion` (Kafka, RabbitMQ) or refuse it (NSQ). Release `go-mq` before the adapter modules.

### Security

- Minimum Go version is now 1.27.4 (GO-2026-6859, `net/http` `MaxBytesReader` crash).

### Documented

- S-085: README and `doc.go` document delivery semantics (no exactly-once; consumers must be
  idempotent) and state that go-mq is an optional facade, list what each adapter drops
  or rejects, and note that the demo apps use the native broker APIs.

### Added

- S-078: `Message.SchemaVersion` and `HeaderSchemaVersion`. Adapters do not propagate them yet.

### Fixed

- S-077: `Chain(nil, ...)` no longer returns a nil handler; it returns a handler that fails every
  message with the new `ErrNilHandler`, so a nil handler can never be treated as success.

## [0.1.0] - 2026-11-30

### Added

- Initial release: `Message`, `Header`, `Producer`, `Consumer`, `Handler`.
- Middleware `Recover` and `Chain`.
- Well-known header constants for TraceID, RequestID, and Locale (`HeaderLocale` / `X-Locale` for consumer-side localization).

### Changed

- README documents broker adapters in `go-kafka/mqadapter`, `go-rabbitmq/mqadapter`, and `go-nsq/mqadapter`.

