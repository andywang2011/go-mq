// Package rabbitmq provides a thin, testable wrapper around RabbitMQ producers and consumers.
//
// Design constraints (for use in application frameworks):
//   - No viper, no global singletons, no log.Fatal inside the library.
//   - Producer and Consumer interfaces are mock-friendly.
//   - Start consumers from a dedicated cmd process (not inside HTTP servers); see README.
//   - Call Close on shutdown. The library does not reconnect: Consume returns an
//     error when it loses the broker, so restart it (or exit) from your app.
//
// Delivery semantics: Publish returns nil only after the broker confirmed the message (publisher confirms, mandatory=true); an unroutable message returns ErrUnroutable and a nack returns ErrPublishNacked. DisablePublisherConfirms switches to at-most-once.
//
// Failed messages: a handler error nacks with requeue until MaxRedelivery
// (default 5) is reached. Use quorum queues: only they report a delivery count.
// On classic queues a redelivered message is not requeued again, including one
// that was redelivered because a consumer stopped. A message that is not
// requeued is discarded unless the queue has a dead-letter exchange.
//
// High availability: multiple broker URLs (failover), startup retry via NewConnWithRetry / NewProducerWithRetry.
// High concurrency: ConsumeWithConcurrency plus PrefetchCount (Qos) tuning.
package rabbitmq
