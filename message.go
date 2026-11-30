package mq

// Well-known header keys for cross-cutting correlation and localization.
const (
	// HeaderTraceID carries a distributed trace identifier.
	HeaderTraceID = "X-Trace-Id"
	// HeaderRequestID carries a per-request correlation identifier.
	HeaderRequestID = "X-Request-Id"
	// HeaderLocale carries a BCP 47 locale tag for consumers that render templates.
	HeaderLocale = "X-Locale"
)

// Header is a string map of message metadata.
type Header map[string]string

// Message is a broker-agnostic payload exchanged by Producer and Consumer.
type Message struct {
	// Topic is the destination topic, exchange routing key, or queue name.
	Topic string
	// Key is an optional partitioning or deduplication key.
	Key string
	// Body is the raw message payload.
	Body []byte
	// Headers holds optional metadata (trace, request id, locale, etc.).
	Headers Header
}
