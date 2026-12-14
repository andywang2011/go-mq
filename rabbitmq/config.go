package rabbitmq

import (
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Config holds RabbitMQ connection settings.
type Config struct {
	// URL is a full amqp:// connection string (highest precedence). It must be
	// set explicitly, or Host/User/Password must be; an empty Config is invalid.
	URL string
	// URLs is a failover list of amqp:// connection strings.
	URLs []string
	// Host is the broker hostname when URL is empty.
	Host string
	// Port is the broker port (default 5672).
	Port int
	// User is the login name. Required when URL/URLs are empty; there is no
	// default and the well-known guest/guest pair is rejected.
	User string
	// Password is the login password. Required when URL/URLs are empty.
	Password string
	// TLS selects amqps:// with a TLS 1.2+ client config for Host/Port/User/Password.
	TLS bool
	// AllowInsecure explicitly permits a non-empty password over plaintext amqp://.
	AllowInsecure bool
	// DisablePublisherConfirms turns off publisher confirms: Publish then
	// returns as soon as the frame is written (at-most-once). Default false:
	// Publish waits for the broker's ack.
	DisablePublisherConfirms bool
	// PublishChannels is the number of channels the producer publishes on, which
	// is how many publishes can wait for the broker's confirm at once (default
	// 4). A single channel serialises publishes: throughput is then one message
	// per round trip.
	PublishChannels int
	// AllowUnroutable publishes with mandatory=false, so a message with no
	// bound queue is silently dropped by the broker. Default false: mandatory
	// is set and an unroutable message makes Publish return ErrUnroutable.
	AllowUnroutable bool
	// Vhost is the virtual host path.
	Vhost string
	// Timeout bounds overall connect operations. It is also used as the TCP
	// dial and handshake timeout when DialTimeout is zero and AMQPConfig is nil.
	Timeout time.Duration
	// Heartbeat is the AMQP heartbeat interval when AMQPConfig is nil.
	Heartbeat time.Duration
	// DialTimeout bounds the TCP dial when AMQPConfig is nil (default: Timeout).
	DialTimeout time.Duration
	// PrefetchCount is applied via Channel.Qos before consume (default 1).
	PrefetchCount int
	// PrefetchGlobal sets the global Qos flag when applying PrefetchCount.
	PrefetchGlobal bool
	// MaxRedelivery is the maximum number of redeliveries allowed for a message
	// whose handler keeps failing (default 5). Once reached the message is
	// rejected with requeue=false: the broker dead-letters it, or DISCARDS it
	// when the queue has no dead-letter exchange. Counting needs the
	// x-delivery-count header (quorum queues, recommended). Classic queues only
	// say whether a message was redelivered, so there a redelivered message is
	// never requeued again, whatever the limit.
	MaxRedelivery int
	// DeadLetterConfigured tells the consumer that failed messages end up in a
	// dead-letter queue because of a broker policy rather than QueueArgs.
	DeadLetterConfigured bool
	// DiscardPoison accepts that a message that failed MaxRedelivery times is
	// dropped for good. Without it, consuming is refused when nothing shows a
	// dead-letter exchange (see ErrPoisonPolicy).
	DiscardPoison bool
	// UnlimitedRedelivery requeues failed messages forever and ignores
	// MaxRedelivery. A message that always fails then blocks the consumer.
	UnlimitedRedelivery bool
	// QueueArgs are the arguments EnsureQueue declares the queue with, for
	// example x-queue-type=quorum or x-dead-letter-exchange. The broker rejects
	// a redeclare of an existing queue with different arguments.
	QueueArgs amqp.Table
	// Retry optional startup connect retry (dial + channel open only).
	Retry RetryConfig
	// AMQPConfig optional full override of driver config (TLS, SASL, etc.).
	AMQPConfig *amqp.Config
	// ErrorHandler optional callback when a message handler returns an error.
	ErrorHandler func(error)
}

const (
	defaultTimeout         = 10 * time.Second
	defaultPrefetchCount   = 1
	defaultPort            = 5672
	defaultTLSPort         = 5671
	defaultMaxRedelivery   = 5
	defaultPublishChannels = 4
)

// ConfigDefault returns production-oriented defaults. URL, or Host with User and
// Password, must still be set explicitly; there is no default broker or credential.
func ConfigDefault() Config {
	return Config{
		Timeout:       defaultTimeout,
		PrefetchCount: defaultPrefetchCount,
		Retry:         DefaultRetryConfig(),
	}
}

// DefaultRetryConfig returns startup retry defaults.
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxAttempts:  3,
		InitialDelay: 100 * time.Millisecond,
		MaxDelay:     5 * time.Second,
		Multiplier:   2.0,
	}
}

// Validate checks the configuration and fills defaults without dialing the broker.
func (c *Config) Validate() error {
	if c.Timeout < 0 || c.Heartbeat < 0 || c.DialTimeout < 0 {
		return fmt.Errorf("%w: durations must not be negative", ErrInvalidConfig)
	}
	if c.Port < 0 || c.Port > 65535 {
		return fmt.Errorf("%w: port %d out of range", ErrInvalidConfig, c.Port)
	}
	if c.PrefetchCount < 0 {
		return fmt.Errorf("%w: prefetch count must not be negative", ErrInvalidConfig)
	}
	if c.PublishChannels < 0 {
		return fmt.Errorf("%w: publish channels must not be negative", ErrInvalidConfig)
	}
	if c.MaxRedelivery < 0 {
		return fmt.Errorf("%w: max redelivery must not be negative", ErrInvalidConfig)
	}
	for _, raw := range append([]string{c.URL}, c.URLs...) {
		if raw == "" {
			continue
		}
		if err := validateURL(raw, c.AllowInsecure); err != nil {
			return err
		}
	}
	if c.URL == "" && len(c.URLs) == 0 {
		if err := c.validateStructured(); err != nil {
			return err
		}
	}
	if c.Timeout == 0 {
		c.Timeout = defaultTimeout
	}
	if c.Port == 0 {
		c.Port = defaultPort
		if c.TLS {
			c.Port = defaultTLSPort
		}
	}
	if c.PrefetchCount < 1 {
		c.PrefetchCount = defaultPrefetchCount
	}
	if c.PublishChannels == 0 {
		c.PublishChannels = defaultPublishChannels
	}
	if c.MaxRedelivery == 0 {
		c.MaxRedelivery = defaultMaxRedelivery
	}
	if c.Retry.MaxAttempts > 0 {
		normalizeRetry(&c.Retry)
	}
	return nil
}

// validateStructured checks Host/User/Password when no URL or URLs are given.
// There is deliberately no default host or credential: a zero-value Config must
// not connect anywhere with a well-known password.
func (c *Config) validateStructured() error {
	if c.Host == "" {
		return fmt.Errorf("%w: set URL, URLs or Host explicitly", ErrInvalidConfig)
	}
	if c.User == "" {
		return fmt.Errorf("%w: user is required", ErrInvalidConfig)
	}
	if c.Password == "" {
		return fmt.Errorf("%w: password is required", ErrInvalidConfig)
	}
	if isGuestCredential(c.User, c.Password) {
		return fmt.Errorf("%w: guest/guest credentials are not allowed", ErrInvalidConfig)
	}
	if !c.TLS && !c.AllowInsecure {
		return fmt.Errorf("%w: password over plaintext amqp:// (set TLS or AllowInsecure)", ErrInvalidConfig)
	}
	return nil
}

func isGuestCredential(user, pass string) bool {
	return user == "guest" && pass == "guest"
}

func validateURL(raw string, allowInsecure bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: parse url: %w", ErrInvalidConfig, err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "amqp" && scheme != "amqps" {
		return fmt.Errorf("%w: unsupported url scheme %q", ErrInvalidConfig, u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("%w: url has no host", ErrInvalidConfig)
	}
	if u.User != nil {
		pass, _ := u.User.Password()
		if isGuestCredential(u.User.Username(), pass) {
			return fmt.Errorf("%w: guest/guest credentials are not allowed", ErrInvalidConfig)
		}
		if pass != "" && scheme == "amqp" && !allowInsecure {
			return fmt.Errorf("%w: password over plaintext amqp:// (use amqps:// or set AllowInsecure)", ErrInvalidConfig)
		}
	}
	return nil
}

// DSN returns an amqp:// (or amqps:// when TLS is set) URL; URL field takes precedence over host parts.
func (c Config) DSN() string {
	if c.URL != "" {
		return c.URL
	}
	vhost := c.Vhost
	path := "%2F"
	if vhost != "" && vhost != "/" {
		path = url.PathEscape(vhost)
	}
	scheme := "amqp"
	if c.TLS {
		scheme = "amqps"
	}
	// The credentials must be escaped: a password such as "p@ss/w:rd" would
	// otherwise change the host or the vhost of the URL.
	userinfo := url.UserPassword(c.User, c.Password).String()
	return fmt.Sprintf("%s://%s@%s/%s", scheme, userinfo, net.JoinHostPort(c.Host, strconv.Itoa(c.Port)), path)
}

// redactDSN hides the password of an AMQP URL.
func redactDSN(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "[unparsable url]"
	}
	return u.Redacted()
}

// String formats the config for logs: Password, URL credentials and the
// AMQPConfig (which can hold SASL credentials) never appear.
func (c Config) String() string {
	urls := make([]string, 0, len(c.URLs))
	for _, u := range c.URLs {
		urls = append(urls, redactDSN(u))
	}
	url := ""
	if c.URL != "" {
		url = redactDSN(c.URL)
	}
	pw := ""
	if c.Password != "" {
		pw = "***"
	}
	return fmt.Sprintf("rabbitmq.Config{URL:%q URLs:%q Host:%q Port:%d User:%q Password:%q TLS:%t AllowInsecure:%t Vhost:%q AMQPConfig:%t}",
		url, urls, c.Host, c.Port, c.User, pw, c.TLS, c.AllowInsecure, c.Vhost, c.AMQPConfig != nil)
}

// GoString keeps %#v from leaking credentials.
func (c Config) GoString() string { return c.String() }

// LogValue implements slog.LogValuer.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.String()) }

// ValidateDSN ensures at least one dial URL can be built.
func (c Config) ValidateDSN() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if len(dsnList(c)) == 0 {
		return ErrNoURL
	}
	return nil
}

// checkPoisonPolicy refuses a configuration under which a failing message is
// dropped without anyone having asked for it.
func (c Config) checkPoisonPolicy() error {
	if c.UnlimitedRedelivery || c.DiscardPoison || c.DeadLetterConfigured {
		return nil
	}
	if _, ok := c.QueueArgs["x-dead-letter-exchange"]; ok {
		return nil
	}
	return ErrPoisonPolicy
}
