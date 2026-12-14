package kafka

import (
	"fmt"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

// SASL mechanism names accepted by Config.SASLMechanism.
const (
	SASLMechanismPlain       = "PLAIN"
	SASLMechanismSCRAMSHA256 = "SCRAM-SHA-256"
	SASLMechanismSCRAMSHA512 = "SCRAM-SHA-512"
)

// scramClient adapts xdg-go/scram to sarama.SCRAMClient (SCRAM-SHA-512).
type scramClient struct {
	hash scram.HashGeneratorFcn
	conv *scram.ClientConversation
}

// Begin prepares a SCRAM-SHA-512 conversation for user/pass.
func (c *scramClient) Begin(user, pass, authzID string) error {
	if c.hash == nil {
		c.hash = scram.SHA512 // the zero value keeps the original behaviour
	}
	client, err := c.hash.NewClient(user, pass, authzID)
	if err != nil {
		return fmt.Errorf("kafka scram: %w", err)
	}
	c.conv = client.NewConversation()
	return nil
}

// Step advances the exchange with the server challenge.
func (c *scramClient) Step(challenge string) (string, error) {
	if c.conv == nil {
		return "", fmt.Errorf("kafka scram: Begin not called")
	}
	return c.conv.Step(challenge)
}

// Done reports whether the exchange has finished (successfully or not).
func (c *scramClient) Done() bool {
	return c.conv != nil && c.conv.Done()
}

// applyMechanism sets the SASL mechanism on sc. Empty means PLAIN.
func applyMechanism(cfg Config, sc *sarama.Config) error {
	switch cfg.SASLMechanism {
	case "", SASLMechanismPlain:
		sc.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	case SASLMechanismSCRAMSHA256:
		sc.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
		sc.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &scramClient{hash: scram.SHA256} }
	case SASLMechanismSCRAMSHA512:
		sc.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		sc.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &scramClient{hash: scram.SHA512} }
	default:
		return fmt.Errorf("%w: unsupported SASLMechanism %q", ErrInvalidConfig, cfg.SASLMechanism)
	}
	return nil
}
