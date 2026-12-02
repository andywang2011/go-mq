// Package mq defines broker-agnostic message queue interfaces and handler middleware.
//
// Design constraints:
//   - No viper, environment variables, or config file paths inside the library.
//   - No global singletons or log.Fatal; constructors belong to concrete adapters.
//   - This module is interfaces + middleware only — no broker SDKs in go.mod.
//   - Producer and Consumer implementations live in adapter packages (for example
//     go-kafka/mqadapter once published); callers inject Config into those adapters.
//   - Consumer.Run blocks until ctx is cancelled or an unrecoverable error occurs;
//     never auto-start inside New* or init.
//   - Concurrent Publish safety is defined by each concrete Producer implementation.
//
// Delivery: go-mq does not promise exactly-once. Consumers must be idempotent; see
// the README "Delivery semantics" section for what each adapter actually does.
//
// Scope: go-mq is an optional facade. Applications that need partitions, delayed
// publish, dead-letter routing or exchanges should use the native go-kafka,
// go-nsq or go-rabbitmq APIs; the adapters expose only the Message fields below.
//
// Locale: set Message.Headers[HeaderLocale] ("X-Locale") when publishing so
// consumers can localize templates/errors without guessing the caller's language.
package mq
