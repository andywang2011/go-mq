// Package mq defines broker-agnostic message queue interfaces and handler middleware.
//
// Design constraints:
//   - No viper, environment variables, or config file paths inside the library.
//   - No global singletons or log.Fatal; constructors belong to concrete adapters.
//   - This module is interfaces + middleware only — no broker SDKs in go.mod.
//   - Producer and Consumer implementations live in the nested modules kafka, nsq and
//     rabbitmq (each with an mqadapter subpackage); callers inject Config into them.
//   - Consumer.Run blocks until ctx is cancelled or an unrecoverable error occurs;
//     never auto-start inside New* or init.
//   - Concurrent Publish safety is defined by each concrete Producer implementation.
//
// Delivery: go-mq does not promise exactly-once. Consumers must be idempotent; see
// the README "Delivery semantics" section for what each adapter actually does.
//
// Scope: go-mq is an optional facade. Applications that need partitions, delayed
// publish, dead-letter routing or exchanges should use the native kafka,
// nsq or rabbitmq packages of this repository; the adapters expose only the Message fields below.
//
// Locale: set Message.Headers[HeaderLocale] ("X-Locale") when publishing so
// consumers can localize templates/errors without guessing the caller's language.
package mq
