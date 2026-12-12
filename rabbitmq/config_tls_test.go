package rabbitmq

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"testing"
)

// S-068: structured fields must not silently produce a plaintext AMQP connection
// when a password is set.
func TestConfig_Validate_passwordOverPlainAMQPRejected(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app", Password: "s3cret"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("plain amqp with password: want ErrInvalidConfig, got %v", err)
	}
	urlCfg := Config{URL: "amqp://app:s3cret@mq.internal:5672/"}
	if err := urlCfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("amqp url with password: want ErrInvalidConfig, got %v", err)
	}
	listCfg := Config{URLs: []string{"amqps://app:s3cret@a:5671/", "amqp://app:s3cret@b:5672/"}}
	if err := listCfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("amqp url in URLs with password: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_Validate_tlsAccepted(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app", Password: "s3cret", TLS: true}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Port != 5671 {
		t.Fatalf("TLS default port: want 5671, got %d", cfg.Port)
	}
	urlCfg := Config{URL: "amqps://app:s3cret@mq.internal:5671/"}
	if err := urlCfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfig_Validate_allowInsecureExplicitOptIn(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app", Password: "s3cret", AllowInsecure: true}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(cfg.DSN(), "amqp://") {
		t.Fatal(cfg.DSN())
	}
	urlCfg := Config{URL: "amqp://app:s3cret@mq.internal:5672/", AllowInsecure: true}
	if err := urlCfg.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfig_Validate_passwordlessPlainURLAllowed(t *testing.T) {
	if err := (&Config{URL: "amqp://mq.internal:5672/"}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestConfig_DSN_tlsUsesAMQPS(t *testing.T) {
	cfg := Config{Host: "mq.internal", Port: 5671, User: "app", Password: "s3cret", TLS: true}
	if got := cfg.DSN(); !strings.HasPrefix(got, "amqps://") {
		t.Fatalf("TLS DSN must use amqps, got %s", got)
	}
}

func TestApplyAMQPConfig_tlsSettings(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app", Password: "s3cret", TLS: true}
	c := applyAMQPConfig(context.Background(), cfg)
	if c.TLSClientConfig == nil {
		t.Fatal("TLS=true must set TLSClientConfig")
	}
	if c.TLSClientConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %x", c.TLSClientConfig.MinVersion)
	}
	if c.TLSClientConfig.ServerName != "mq.internal" {
		t.Fatalf("ServerName = %q", c.TLSClientConfig.ServerName)
	}
}

func TestApplyAMQPConfig_noTLSWhenDisabled(t *testing.T) {
	c := applyAMQPConfig(context.Background(), Config{Host: "h"})
	if c.TLSClientConfig != nil {
		t.Fatal("TLS must stay off when TLS=false")
	}
}
