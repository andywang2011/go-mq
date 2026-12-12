package kafka

import (
	"errors"
	"github.com/IBM/sarama"
	"testing"
)

// S-075: SASL PLAIN must not be allowed without TLS, nor with empty credentials.
func TestConfig_Validate_saslWithoutTLSRejected(t *testing.T) {
	cfg := Config{Brokers: []string{"b:9092"}, SASLEnable: true, SASLUser: "u", SASLPassword: "p"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SASL without TLS: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_Validate_saslEmptyCredentialsRejected(t *testing.T) {
	for name, cfg := range map[string]Config{
		"empty user":     {Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true, SASLPassword: "p"},
		"empty password": {Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true, SASLUser: "u"},
		"both empty":     {Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true},
	} {
		cfg := cfg
		if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: want ErrInvalidConfig, got %v", name, err)
		}
	}
}

func TestConfig_Validate_saslWithTLSAccepted(t *testing.T) {
	cfg := Config{Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true, SASLUser: "u", SASLPassword: "p"}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfig_Validate_noSASLNoTLSStillAccepted(t *testing.T) {
	cfg := Config{Brokers: []string{"b:9092"}}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestApplyConnection_saslWithoutTLSRejected(t *testing.T) {
	cfg := Config{Brokers: []string{"b:9092"}, SASLEnable: true, SASLUser: "u", SASLPassword: "p"}
	if err := applyConnection(cfg, sarama.NewConfig()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("applyConnection: want ErrInvalidConfig, got %v", err)
	}
}
