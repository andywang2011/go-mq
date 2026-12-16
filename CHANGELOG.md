# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.1] - 2026-12-16

### Documentation

- Added `examples/inmemory`, a standalone program covering a scenario the README cannot show in one snippet. It is a separate module with a `replace` onto this checkout, and CI builds and vets it, so it cannot go stale.
- `README.md` carries the standard badge row (pkg.go.dev, the `test` workflow, the licence), so the published repository states its build and licence status up front.
- The `Examples` section now states where runnable examples are, rather than asking the reader to go looking in the test files.
- The AI agent-context files (`CLAUDE.md` / `AGENTS.md`, `.claude/skills/*/SKILL.md`, `.cursor/rules/*.mdc`) are now in English, so a consumer's coding agent can read the architecture rules it is expected to follow. `scripts/check_no_han.py` no longer exempts them, and now also covers `.mdc` and `.sql`, so this cannot regress.
- Agent-context files (`CLAUDE.md` / `AGENTS.md`, `.claude/skills/*/SKILL.md`, `.cursor/rules/*.mdc`) no longer link to monorepo files that are not published with this repository; those references are now plain text. The `.cursor/rules` glob matches this repository's own files instead of a path that only exists in the monorepo.
- Added the missing English godoc on the `nsq.ProducerConfig` type, so every exported identifier in this module is documented on pkg.go.dev.
- The `kafka`, `nsq` and `rabbitmq` READMEs link the repository's `LICENSE` at `../LICENSE`; the path they used resolved to a file that does not exist in those directories.

### Changed

- README: the "optional facade" note no longer names specific downstream applications.

## [0.4.0] - 2026-12-14

### Added

- `mq.Delivery` (`Message.Delivery`): consumer-side `ID` and `Attempt` so handlers can deduplicate. Filled by the three `mqadapter` consumers; ignored by producers.

## [0.3.1] - 2026-12-12

### Security

- Security: `kafka` module upgrades `golang.org/x/net` to v0.64.0 (and `x/crypto`, `x/sys`, `x/text`) to pick up the `idna.Profile.ToASCII` fix.

## [0.3.0] - 2026-12-12

### Changed (BREAKING)

- The repository now hosts the broker drivers as nested Go modules, merged from the former go-kafka, go-nsq and go-rabbitmq repositories (now deprecated): `github.com/andywang2011/go-mq/kafka`, `.../nsq`, `.../rabbitmq`, each with its `mqadapter` subpackage. The root module still has no broker SDK in its dependency graph.
- Import path migration: `github.com/andywang2011/go-kafka[/mqadapter]` becomes `github.com/andywang2011/go-mq/kafka[/mqadapter]`; likewise `go-nsq` becomes `go-mq/nsq` and `go-rabbitmq` becomes `go-mq/rabbitmq`. APIs are unchanged.
- Nested example modules and `cover.out` files were dropped; `example_test.go` covers the examples.

### Added

- CI matrix over the four modules (vet, race tests, staticcheck, blocking govulncheck) and the README headings check.

## [0.2.0] - 2026-12-11

### Documentation

- Adapters now propagate `Message.SchemaVersion` (Kafka, RabbitMQ) or refuse it (NSQ). Release `go-mq` before the adapter modules.

### Security

- Minimum Go version is now 1.27.4 (GO-2026-6859, `net/http` `MaxBytesReader` crash).

### Documented

- S-085: README and `doc.go` document delivery semantics (no exactly-once; consumers must be
  idempotent) and state that go-mq is an optional facade, list what each adapter drops
  or rejects, and note that the demo apps use the native broker APIs.

### Added

- S-078: `Message.SchemaVersion` and `HeaderSchemaVersion`.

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

