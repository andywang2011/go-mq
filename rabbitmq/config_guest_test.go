package rabbitmq

import (
	"errors"
	"strings"
	"testing"
)

// S-006: an empty config must not fall back to 127.0.0.1 + guest/guest.
func TestConfig_Validate_emptyRejected(t *testing.T) {
	cfg := Config{}
	err := cfg.Validate()
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty config: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_Validate_hostWithoutUserRejected(t *testing.T) {
	cfg := Config{Host: "mq.internal"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("host without user: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_Validate_userWithoutPasswordRejected(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("user without password: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_Validate_guestGuestRejected(t *testing.T) {
	cfg := Config{Host: "127.0.0.1", User: "guest", Password: "guest"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("guest/guest fields: want ErrInvalidConfig, got %v", err)
	}
	cfg = Config{URL: "amqp://guest:guest@127.0.0.1:5672/"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("guest/guest url: want ErrInvalidConfig, got %v", err)
	}
	cfg = Config{URLs: []string{"amqp://ok@a:5672/", "amqp://guest:guest@b:5672/"}}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("guest/guest in URLs: want ErrInvalidConfig, got %v", err)
	}
}

func TestConfig_DSN_neverInjectsGuest(t *testing.T) {
	dsn := Config{Host: "h", Port: 5672}.DSN()
	if strings.Contains(dsn, "guest") {
		t.Fatalf("DSN injected guest default: %s", dsn)
	}
}

func TestConfigDefault_isNotConnectable(t *testing.T) {
	cfg := ConfigDefault()
	if err := cfg.ValidateDSN(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ConfigDefault must require explicit URL: got %v", err)
	}
}

func TestConfig_Validate_explicitStructuredOK(t *testing.T) {
	cfg := Config{Host: "mq.internal", User: "app", Password: "s3cret", AllowInsecure: true}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.Port != 5672 {
		t.Fatalf("port default lost: %d", cfg.Port)
	}
}
