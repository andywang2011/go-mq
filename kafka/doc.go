// Package kafka provides a thin, testable wrapper around IBM Sarama for producers and consumer groups.
//
// Design constraints (for use in application frameworks):
//   - No viper, no global singletons, no log.Fatal inside the library.
//   - Constructors return interfaces (Producer, GroupConsumer) for mocking.
//   - ConfigDefault() for connection Config; ProducerConfigDefault() for producer tuning.
//   - Consumers use NewConsumer + Start(ctx) + Close(); start them from main or a dedicated cmd process.
//
// Producers:
//   - NewSyncProducer — blocking send per call.
//   - NewAsyncProducer — pipelined send with SendMessage still waiting for broker ack (goroutine-safe).
//
// Consumers:
//   - NewConsumer / NewConsumerWithDLQ — worker pool, retries, optional dead-letter topic.
//
// Consumer concurrency and offsets:
//   - Partitions are consumed in parallel (one claim per partition). Within a
//     partition messages are handled one at a time by default (Concurrency 1),
//     which keeps per-key order.
//   - Concurrency > 1 runs several messages of the same partition at once and
//     requires ConsumerConfig.AllowPartitionConcurrency; per-key order is lost.
//   - Offsets are always committed in order: a message's offset is marked only
//     after every earlier message of that partition has been handled or
//     dead-lettered. A message that is still running (or failed and was not
//     dead-lettered) holds back the commit of later ones, so they are
//     redelivered too after a crash or rebalance (at-least-once).
//
// Failed messages:
//   - After MaxRetries a message goes to the DLQ when one is configured.
//   - Without a DLQ it is not committed: the handler is retried in place every
//     ConsumeRetryDelay until it succeeds, which blocks that partition only, so
//     production consumers should configure a DLQ. ConsumerConfig.DropPoisonWithoutDLQ
//     discards it instead.
package kafka
