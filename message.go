package mq

// Well-known header keys for cross-cutting correlation and localization.
const (
	// HeaderTraceID carries a distributed trace identifier.
	HeaderTraceID = "X-Trace-Id"
	// HeaderRequestID carries a per-request correlation identifier.
	HeaderRequestID = "X-Request-Id"
	// HeaderLocale carries a BCP 47 (or primary subtag) locale for consumers that
	// render templates or localize errors. Producers should set Message.Headers[HeaderLocale]
	// from the request locale (for example locale.FromContext); consumers read it
	// before building user-visible content.
	HeaderLocale = "X-Locale"
	// HeaderSchemaVersion is the header carrying Message.SchemaVersion. The Kafka and
	// RabbitMQ adapters map it in both directions; NSQ has no headers.
	HeaderSchemaVersion = "X-Schema-Version"
)

// Header is a string map of message metadata.
type Header map[string]string

// Delivery describes how a consumed message reached the handler, so a handler
// can deduplicate: delivery is at-least-once and the same message can arrive
// again. It is the zero value on a message about to be published.
type Delivery struct {
	// ID identifies the message across redeliveries. Kafka: "topic/partition/offset".
	// NSQ: the id nsqd assigned. RabbitMQ: the MessageId the publisher set, empty
	// when it set none (the broker has no other stable id).
	ID string
	// Attempt is the 1-based delivery attempt when the broker reports it (NSQ;
	// RabbitMQ quorum queues, and 2 on a classic queue when Redelivered is set).
	// Zero means unknown, as on Kafka, where redelivery is a re-read of an offset.
	Attempt int
}

// Message is a broker-agnostic payload exchanged by Producer and Consumer.
type Message struct {
	// Topic is the destination topic, exchange routing key, or queue name.
	Topic string
	// Key is an optional partitioning or deduplication key. Kafka uses it to pick a
	// partition (hash partitioner); the NSQ adapter does not carry Key or Headers.
	Key string
	// Body is the raw message payload.
	Body []byte
	// Headers holds optional metadata. Well-known keys:
	//   - HeaderTraceID / HeaderRequestID for correlation
	//   - HeaderLocale ("X-Locale") for consumer-side localization
	Headers Header
	// SchemaVersion is the payload schema version. Zero means unversioned (legacy).
	// Consumers should reject versions they do not understand instead of guessing.
	// The Kafka and RabbitMQ adapters carry it as HeaderSchemaVersion; the NSQ adapter
	// refuses to publish a versioned message.
	SchemaVersion int
	// Delivery is filled by the Consumer adapters and ignored by Producers.
	Delivery Delivery
}
