package kafka

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/IBM/sarama"
)

func TestConfigNeverPrintsCredentials(t *testing.T) {
	c := Config{Brokers: []string{"b:9093"}, SASLEnable: true, SASLUser: "svc", SASLPassword: "sasl-secret", TLSEnable: true, TLSKey: "PRIVATE-KEY-PEM"}
	var sb strings.Builder
	slog.New(slog.NewTextHandler(&sb, nil)).Info("cfg", "config", c)
	for _, out := range []string{fmt.Sprintf("%v", c), fmt.Sprintf("%+v", c), fmt.Sprintf("%#v", c), sb.String()} {
		if strings.Contains(out, "sasl-secret") || strings.Contains(out, "PRIVATE-KEY-PEM") {
			t.Fatalf("secret leaked: %s", out)
		}
		if !strings.Contains(out, "b:9093") {
			t.Fatalf("brokers should stay visible: %s", out)
		}
	}
}

func TestSCRAMSHA256IsSupported(t *testing.T) {
	c := Config{Brokers: []string{"b:9093"}, SASLEnable: true, SASLUser: "u", SASLPassword: "p", SASLMechanism: SASLMechanismSCRAMSHA256, TLSEnable: true}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	sc := sarama.NewConfig()
	if err := applyConnection(c, sc); err != nil {
		t.Fatal(err)
	}
	if sc.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA256 {
		t.Fatalf("mechanism = %q", sc.Net.SASL.Mechanism)
	}
	cl := sc.Net.SASL.SCRAMClientGeneratorFunc()
	if err := cl.Begin("u", "p", ""); err != nil {
		t.Fatal(err)
	}
	first, err := cl.Step("")
	if err != nil || !strings.HasPrefix(first, "n,,n=u,r=") {
		t.Fatalf("client-first = %q err=%v", first, err)
	}
}
