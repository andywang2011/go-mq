package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
)

// Config holds connection settings (brokers, SASL, TLS) shared by producers and consumers.
type Config struct {
	// Brokers is the list of broker addresses (required), e.g. []string{"host1:9092"}.
	Brokers []string

	// KafkaVersion is the broker protocol version string (e.g. "3.6.0"). Empty defaults to V4_1_0_0.
	KafkaVersion string

	// SASLEnable enables SASL authentication (PLAIN mechanism only). Validate
	// requires TLSEnable and non-empty SASLUser/SASLPassword when it is set.
	SASLEnable bool
	// SASLUser is the SASL username when SASLEnable is true.
	SASLUser string
	// SASLMechanism selects the SASL mechanism: "" or SASLMechanismPlain (default),
	// or SASLMechanismSCRAMSHA512.
	SASLMechanism string
	// SASLPassword is the SASL password when SASLEnable is true.
	SASLPassword string

	// TLSEnable enables TLS. TLSCA alone (server verification) is sufficient;
	// TLSCert and TLSKey add mutual TLS and must be set together.
	TLSEnable bool
	// TLSInsecureSkipVerify skips server certificate verification (dev/debug only).
	TLSInsecureSkipVerify bool
	// TLSCert is the client certificate PEM for mutual TLS.
	TLSCert string
	// TLSKey is the client private key PEM.
	TLSKey string
	// TLSCA is the root CA PEM used to verify broker certificates.
	TLSCA string
}

// ConfigDefault returns connection defaults; Brokers must still be set before use.
func ConfigDefault() Config { return Config{KafkaVersion: ""} }

// ValidateBrokers ensures brokers is non-empty.
// String formats the config for logs with SASLPassword and TLSKey masked.
func (c Config) String() string {
	mask := func(s string) string {
		if s == "" {
			return ""
		}
		return "***"
	}
	return fmt.Sprintf("kafka.Config{Brokers:%q KafkaVersion:%q SASLEnable:%t SASLUser:%q SASLMechanism:%q SASLPassword:%q TLSEnable:%t TLSInsecureSkipVerify:%t TLSCert:%t TLSKey:%q TLSCA:%t}",
		c.Brokers, c.KafkaVersion, c.SASLEnable, c.SASLUser, c.SASLMechanism, mask(c.SASLPassword),
		c.TLSEnable, c.TLSInsecureSkipVerify, c.TLSCert != "", mask(c.TLSKey), c.TLSCA != "")
}

// GoString keeps %#v from leaking credentials.
func (c Config) GoString() string { return c.String() }

// LogValue implements slog.LogValuer.
func (c Config) LogValue() slog.Value { return slog.StringValue(c.String()) }

func (c Config) ValidateBrokers() error {
	if len(c.Brokers) == 0 {
		return errors.New("kafka: brokers are required")
	}
	return nil
}

// Validate checks connection config.
func (c *Config) Validate() error {
	if err := c.ValidateBrokers(); err != nil {
		return err
	}
	if c.KafkaVersion != "" {
		if _, err := sarama.ParseKafkaVersion(c.KafkaVersion); err != nil {
			return fmt.Errorf("%w: invalid KafkaVersion: %w", ErrInvalidConfig, err)
		}
	}
	if c.SASLEnable {
		switch c.SASLMechanism {
		case "", SASLMechanismPlain, SASLMechanismSCRAMSHA256, SASLMechanismSCRAMSHA512:
		default:
			return fmt.Errorf("%w: unsupported SASLMechanism %q", ErrInvalidConfig, c.SASLMechanism)
		}
		if !c.TLSEnable {
			return fmt.Errorf("%w: SASL PLAIN requires TLSEnable (credentials would be sent in clear text)", ErrInvalidConfig)
		}
		if c.SASLUser == "" || c.SASLPassword == "" {
			return fmt.Errorf("%w: SASLUser and SASLPassword are required when SASLEnable is true", ErrInvalidConfig)
		}
	}
	return nil
}

// SaramaVersion returns the parsed Kafka protocol version for Sarama.
func (c Config) SaramaVersion() sarama.KafkaVersion {
	if c.KafkaVersion == "" {
		return sarama.V4_1_0_0
	}
	v, err := sarama.ParseKafkaVersion(c.KafkaVersion)
	if err != nil {
		return sarama.V4_1_0_0
	}
	return v
}

// BuildTLS returns *tls.Config when TLSEnable is true, otherwise nil.
//
// TLSCA, when set, becomes the root pool (CA-only is valid for server-auth TLS).
// TLSCert and TLSKey must be set together for mutual TLS. With none of them set
// the system root pool is used.
func (c Config) BuildTLS() (*tls.Config, error) {
	if !c.TLSEnable {
		return nil, nil
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return nil, fmt.Errorf("kafka tls: TLSCert and TLSKey must be set together")
	}
	tc := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: c.TLSInsecureSkipVerify, //nolint:gosec // G402: explicit opt-in flag, documented dev/debug only
	}
	if c.TLSCert != "" {
		cert, err := tls.X509KeyPair([]byte(c.TLSCert), []byte(c.TLSKey))
		if err != nil {
			return nil, fmt.Errorf("kafka tls client cert: %w", err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	if c.TLSCA != "" {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM([]byte(c.TLSCA)) {
			return nil, fmt.Errorf("kafka tls ca parse failed")
		}
		tc.RootCAs = pool
	}
	return tc, nil
}
