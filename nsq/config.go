package nsq

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"time"

	nsqio "github.com/nsqio/go-nsq"
)

// ProducerConfig holds nsqd connection settings for a producer.
// maskSecret renders a secret for logs.
func maskSecret(s string) string {
	if s == "" {
		return ""
	}
	return "***"
}

// String formats the config for logs with AuthSecret masked.
func (c ProducerConfig) String() string {
	return fmt.Sprintf("nsq.ProducerConfig{Address:%q Addresses:%q TLS:%t AuthSecret:%q Snappy:%t Deflate:%t NSQConfig:%t}",
		c.Address, c.Addresses, c.TLSConfig != nil, maskSecret(c.AuthSecret), c.Snappy, c.Deflate, c.NSQConfig != nil)
}

// GoString keeps %#v from leaking the secret.
func (c ProducerConfig) GoString() string { return c.String() }

// LogValue implements slog.LogValuer.
func (c ProducerConfig) LogValue() slog.Value { return slog.StringValue(c.String()) }

// String formats the config for logs with AuthSecret masked.
func (c ConsumerConfig) String() string {
	return fmt.Sprintf("nsq.ConsumerConfig{LookupAddress:%q LookupAddresses:%q TLS:%t AuthSecret:%q NSQConfig:%t}",
		c.LookupAddress, c.LookupAddresses, c.TLSConfig != nil, maskSecret(c.AuthSecret), c.NSQConfig != nil)
}

// GoString keeps %#v from leaking the secret.
func (c ConsumerConfig) GoString() string { return c.String() }

// LogValue implements slog.LogValuer.
func (c ConsumerConfig) LogValue() slog.Value { return slog.StringValue(c.String()) }

// ProducerConfig configures a Producer: which nsqd nodes to publish to, and the
// TLS and auth settings used to reach them. Validate requires an address and
// refuses an AuthSecret that would travel in clear text.
type ProducerConfig struct {
	// TLSConfig, when set, makes the connection to nsqd use TLS with this
	// configuration (nsqd must run with --tls-required or --tls-cert). Nil means
	// plaintext, which is only acceptable on a trusted network.
	TLSConfig *tls.Config
	// AuthSecret is sent to nsqd for its auth server; it travels in clear text
	// unless TLS is on, so Validate refuses it without TLSConfig (or an
	// NSQConfig with TlsV1) unless AllowInsecureAuth is set.
	AuthSecret string
	// AllowInsecureAuth permits AuthSecret over a plaintext connection.
	AllowInsecureAuth bool

	// Address is the nsqd host:port; required unless Addresses is set.
	Address string
	// Addresses lists several nsqd nodes; publishing uses one and moves to the
	// next when it fails. Takes precedence over Address.
	Addresses []string
	// DialTimeout, ReadTimeout, WriteTimeout map to nsqio.Config when NSQConfig is nil.
	DialTimeout time.Duration
	// ReadTimeout bounds read operations on the producer connection.
	ReadTimeout time.Duration
	// WriteTimeout bounds write operations on the producer connection.
	WriteTimeout time.Duration
	// Snappy enables Snappy compression when NSQConfig is nil.
	Snappy bool
	// Deflate enables Deflate compression when NSQConfig is nil.
	Deflate bool
	// Retry optional startup connect retry (connect + ping only).
	Retry RetryConfig
	// NSQConfig optional full override of driver config.
	NSQConfig *nsqio.Config
}

// ConsumerConfig holds nsqlookupd discovery settings.
type ConsumerConfig struct {
	// TLSConfig and AuthSecret behave as in ProducerConfig, for the nsqd
	// connections the consumer opens after lookup.
	TLSConfig         *tls.Config
	AuthSecret        string
	AllowInsecureAuth bool

	// LookupAddress single lookupd (used when LookupAddresses is empty).
	LookupAddress string
	// LookupAddresses multiple lookupd nodes for HA.
	LookupAddresses []string
	// LookupdPollInterval is how often the consumer polls lookupd.
	LookupdPollInterval time.Duration
	// NSQConfig optional full override before topology fields are applied.
	NSQConfig *nsqio.Config
	// DisableBackoff stops the consumer from slowing down while handlers fail.
	// By default the driver's backoff applies (NSQConfig.MaxBackoffDuration, 2m).
	DisableBackoff bool
}

// Topology defines topic/channel subscription and consumer concurrency.
type Topology struct {
	// Topic is the NSQ topic name (required).
	Topic string
	// Channel is the NSQ channel name (required).
	Channel string
	// Concurrency is the number of concurrent message handlers (default 10).
	Concurrency int
	// MaxAttempts is the max delivery attempts before giving up (default 5).
	// What giving up does is set by OnGiveUp and DiscardOnGiveUp; with neither,
	// the message is kept and retried further.
	MaxAttempts uint16
	// RequeueDelay is the delay before requeueing a failed message (default 90s,
	// minimum 1s).
	RequeueDelay time.Duration
	// OnGiveUp takes over a message past MaxAttempts, for example by publishing
	// it to a dead-letter topic. nil finishes the message; an error requeues it.
	OnGiveUp func(*nsqio.Message) error
	// DiscardOnGiveUp finishes (deletes) a message past MaxAttempts when
	// OnGiveUp is nil.
	DiscardOnGiveUp bool
}

// RetryConfig controls exponential-backoff retry during producer startup.
type RetryConfig struct {
	// MaxAttempts is the total number of attempts (including the first).
	MaxAttempts int
	// InitialDelay is the first backoff pause.
	InitialDelay time.Duration
	// MaxDelay caps exponential backoff.
	MaxDelay time.Duration
	// Multiplier scales delay after each failed attempt.
	Multiplier float64
}

const (
	defaultConcurrency  = 10
	defaultMaxAttempts  = 5
	defaultRequeueDelay = 90 * time.Second
	minRequeueDelay     = time.Second
	defaultDialTimeout  = time.Second
	defaultReadTimeout  = 60 * time.Second
	defaultWriteTimeout = time.Second
)

// ConfigDefault returns producer-oriented defaults (Address must still be set).
func ConfigDefault() ProducerConfig {
	return ProducerConfig{
		DialTimeout:  defaultDialTimeout,
		ReadTimeout:  defaultReadTimeout,
		WriteTimeout: defaultWriteTimeout,
		Retry:        DefaultRetryConfig(),
	}
}

// DefaultTopology returns consumer topology defaults (Topic/Channel must still be set).
func DefaultTopology() Topology {
	return Topology{
		Concurrency:  defaultConcurrency,
		MaxAttempts:  defaultMaxAttempts,
		RequeueDelay: defaultRequeueDelay,
	}
}

// DefaultRetryConfig returns production-safe retry defaults for producer startup.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxAttempts:  3,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     5 * time.Second,
		Multiplier:   2.0,
	}
}

// Validate checks producer config.
func (c *ProducerConfig) Validate() error {
	if c.Address == "" && len(c.Addresses) == 0 {
		return fmt.Errorf("%w: producer address is required", ErrInvalidConfig)
	}
	if err := requireTLSForAuth(c.AuthSecret, c.TLSConfig, c.NSQConfig, c.AllowInsecureAuth); err != nil {
		return err
	}
	if c.Retry.MaxAttempts > 0 {
		normalizeRetry(&c.Retry)
	}
	return nil
}

// requireTLSForAuth refuses to send an auth secret over a plaintext connection.
func requireTLSForAuth(secret string, tlsConf *tls.Config, nsqConf *nsqio.Config, allow bool) error {
	if secret == "" || allow || tlsConf != nil || (nsqConf != nil && nsqConf.TlsV1) {
		return nil
	}
	return fmt.Errorf("%w: AuthSecret would be sent in clear text; set TLSConfig or AllowInsecureAuth", ErrInvalidConfig)
}

// Validate checks consumer lookup config.
func (c *ConsumerConfig) Validate() error {
	if c.LookupAddress == "" && len(c.LookupAddresses) == 0 {
		return fmt.Errorf("%w: lookup address or lookup_addresses is required", ErrInvalidConfig)
	}
	return requireTLSForAuth(c.AuthSecret, c.TLSConfig, c.NSQConfig, c.AllowInsecureAuth)
}

// Validate checks topology and applies defaults.
func (t *Topology) Validate() error {
	if t.Topic == "" || t.Channel == "" {
		return fmt.Errorf("%w: topic and channel are required", ErrInvalidConfig)
	}
	if t.Concurrency < 1 {
		t.Concurrency = defaultConcurrency
	}
	if t.MaxAttempts == 0 {
		t.MaxAttempts = defaultMaxAttempts
	}
	if t.RequeueDelay <= 0 {
		t.RequeueDelay = defaultRequeueDelay
	}
	if t.RequeueDelay < minRequeueDelay {
		t.RequeueDelay = minRequeueDelay
	}
	return nil
}

func normalizeRetry(r *RetryConfig) {
	if r.MaxAttempts <= 0 {
		*r = DefaultRetryConfig()
	}
	if r.InitialDelay <= 0 {
		r.InitialDelay = DefaultRetryConfig().InitialDelay
	}
	if r.MaxDelay <= 0 {
		r.MaxDelay = DefaultRetryConfig().MaxDelay
	}
	if r.Multiplier <= 0 {
		r.Multiplier = DefaultRetryConfig().Multiplier
	}
	if r.MaxDelay < r.InitialDelay {
		r.MaxDelay = r.InitialDelay
	}
}
