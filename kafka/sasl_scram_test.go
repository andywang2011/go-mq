package kafka

import (
	"errors"
	"testing"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

// S-075 (item 3): SCRAM-SHA-512 must be selectable and must actually authenticate.

func scramServerFor(t *testing.T, user, pass string) *scram.Server {
	t.Helper()
	cl, err := scram.SHA512.NewClient(user, pass, "")
	if err != nil {
		t.Fatal(err)
	}
	stored, err := cl.GetStoredCredentialsWithError(scram.KeyFactors{Salt: "salt-1", Iters: 4096})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := scram.SHA512.NewServer(func(u string) (scram.StoredCredentials, error) {
		if u != user {
			return scram.StoredCredentials{}, errors.New("unknown user")
		}
		return stored, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// runSCRAM drives the sarama-facing client against the xdg-go server and returns
// whether the server accepted the credentials.
func runSCRAM(t *testing.T, gen sarama.SCRAMClient, srv *scram.Server, user, pass string) bool {
	t.Helper()
	if err := gen.Begin(user, pass, ""); err != nil {
		t.Fatal(err)
	}
	conv := srv.NewConversation()
	challenge := ""
	for i := 0; i < 10 && !gen.Done(); i++ {
		resp, err := gen.Step(challenge)
		if err != nil {
			return false
		}
		if gen.Done() {
			break
		}
		challenge, err = conv.Step(resp)
		if err != nil {
			return false
		}
	}
	return gen.Done() && conv.Valid()
}

func TestApplyConnection_SCRAMSHA512SetsMechanismAndGenerator(t *testing.T) {
	sc := sarama.NewConfig()
	cfg := Config{
		Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true,
		SASLMechanism: SASLMechanismSCRAMSHA512, SASLUser: "u", SASLPassword: "p",
	}
	if err := applyConnection(cfg, sc); err != nil {
		t.Fatal(err)
	}
	if sc.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA512 {
		t.Fatalf("mechanism = %q, want SCRAM-SHA-512", sc.Net.SASL.Mechanism)
	}
	if sc.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("SCRAMClientGeneratorFunc must be set for SCRAM-SHA-512")
	}
}

func TestSCRAMSHA512_authenticatesAgainstServer(t *testing.T) {
	sc := sarama.NewConfig()
	cfg := Config{
		Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true,
		SASLMechanism: SASLMechanismSCRAMSHA512, SASLUser: "alice", SASLPassword: "correct-horse",
	}
	if err := applyConnection(cfg, sc); err != nil {
		t.Fatal(err)
	}
	if sc.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("no SCRAM generator")
	}
	srv := scramServerFor(t, "alice", "correct-horse")
	if !runSCRAM(t, sc.Net.SASL.SCRAMClientGeneratorFunc(), srv, "alice", "correct-horse") {
		t.Fatal("valid credentials were rejected")
	}
}

func TestSCRAMSHA512_wrongPasswordRejected(t *testing.T) {
	srv := scramServerFor(t, "alice", "correct-horse")
	gen := &scramClient{}
	if runSCRAM(t, gen, srv, "alice", "wrong-password") {
		t.Fatal("wrong password was accepted")
	}
}

func TestConfig_Validate_SCRAMRequiresTLSAndCredentials(t *testing.T) {
	cases := map[string]Config{
		"no TLS":      {Brokers: []string{"b:9092"}, SASLEnable: true, SASLMechanism: SASLMechanismSCRAMSHA512, SASLUser: "u", SASLPassword: "p"},
		"no password": {Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true, SASLMechanism: SASLMechanismSCRAMSHA512, SASLUser: "u"},
	}
	for name, cfg := range cases {
		cfg := cfg
		if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: want ErrInvalidConfig, got %v", name, err)
		}
	}
}

func TestConfig_Validate_unknownMechanismRejected(t *testing.T) {
	cfg := Config{Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true,
		SASLMechanism: "OAUTHBEARER", SASLUser: "u", SASLPassword: "p"}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("want ErrInvalidConfig, got %v", err)
	}
}

func TestApplyConnection_defaultMechanismStillPlain(t *testing.T) {
	sc := sarama.NewConfig()
	cfg := Config{Brokers: []string{"b:9092"}, SASLEnable: true, TLSEnable: true, SASLUser: "u", SASLPassword: "p"}
	if err := applyConnection(cfg, sc); err != nil {
		t.Fatal(err)
	}
	if sc.Net.SASL.Mechanism != sarama.SASLTypePlaintext {
		t.Fatalf("empty mechanism must stay PLAIN, got %q", sc.Net.SASL.Mechanism)
	}
}
