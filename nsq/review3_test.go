package nsq

import (
	"crypto/tls"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	nsqio "github.com/nsqio/go-nsq"
)

func TestProducerTLSAndAuthSecretAreApplied(t *testing.T) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "nsqd.example"}
	c := applyProducerConfig(ProducerConfig{Address: "a:4150", TLSConfig: tc, AuthSecret: "s3cret"})
	if !c.TlsV1 || c.TlsConfig != tc || c.AuthSecret != "s3cret" {
		t.Fatalf("security not applied: tls=%v auth=%q", c.TlsV1, c.AuthSecret)
	}
	// A caller-supplied NSQConfig keeps its own settings and still gets them.
	own := nsqio.NewConfig()
	c = applyProducerConfig(ProducerConfig{Address: "a:4150", NSQConfig: own, TLSConfig: tc, AuthSecret: "s3cret"})
	if c != own || !c.TlsV1 || c.AuthSecret != "s3cret" {
		t.Fatal("security must also be applied to a supplied NSQConfig")
	}
	plain := applyProducerConfig(ProducerConfig{Address: "a:4150"})
	if plain.TlsV1 || plain.AuthSecret != "" {
		t.Fatal("nothing configured must stay plaintext")
	}
}

func TestConsumerTLSIsApplied(t *testing.T) {
	topo := DefaultTopology()
	tc := &tls.Config{MinVersion: tls.VersionTLS12}
	c := applyConsumerConfig(&topo, ConsumerConfig{LookupAddress: "l:4161", TLSConfig: tc, AuthSecret: "x"})
	if !c.TlsV1 || c.AuthSecret != "x" {
		t.Fatal("consumer TLS/auth not applied")
	}
}

func TestConfigsNeverPrintAuthSecret(t *testing.T) {
	p := ProducerConfig{Address: "a:4150", AuthSecret: "nsq-secret"}
	c := ConsumerConfig{LookupAddress: "l:4161", AuthSecret: "nsq-secret"}
	var sb strings.Builder
	slog.New(slog.NewTextHandler(&sb, nil)).Info("cfg", "p", p, "c", c)
	for _, out := range []string{fmt.Sprintf("%v %+v %#v", p, p, p), fmt.Sprintf("%v %+v %#v", c, c, c), sb.String()} {
		if strings.Contains(out, "nsq-secret") {
			t.Fatalf("secret leaked: %s", out)
		}
	}
}
