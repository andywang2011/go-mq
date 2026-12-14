package rabbitmq

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// A password with URL metacharacters must stay inside the userinfo and not
// change the host or vhost of the DSN.
func TestDSNEscapesCredentials(t *testing.T) {
	c := Config{Host: "mq.example", Port: 5671, TLS: true, User: "svc@corp", Password: "p@ss/w:rd#1", Vhost: "/orders"}
	u, err := amqp.ParseURI(c.DSN())
	if err != nil {
		t.Fatalf("DSN %q does not parse: %v", c.DSN(), err)
	}
	if u.Host != "mq.example" || u.Port != 5671 || u.Username != "svc@corp" || u.Password != "p@ss/w:rd#1" || u.Vhost != "/orders" {
		t.Fatalf("parsed = %+v", u)
	}
	c.Host, c.Vhost = "::1", ""
	if u, err := amqp.ParseURI(c.DSN()); err != nil || u.Host != "::1" || u.Vhost != "/" {
		t.Fatalf("ipv6: %+v %v", u, err)
	}
}

func TestConfigNeverPrintsCredentials(t *testing.T) {
	c := Config{
		URL: "amqps://bob:s3cret@mq.example/", URLs: []string{"amqps://al:t0ps3cret@mq2.example/"},
		Host: "h", User: "u", Password: "pw-secret",
		AMQPConfig: &amqp.Config{SASL: []amqp.Authentication{&amqp.PlainAuth{Username: "u", Password: "sasl-secret"}}},
	}
	var sb strings.Builder
	h := slog.NewTextHandler(&sb, nil)
	slog.New(h).Info("cfg", "config", c)
	for _, out := range []string{fmt.Sprintf("%v", c), fmt.Sprintf("%+v", c), fmt.Sprintf("%#v", c), c.String(), sb.String()} {
		for _, secret := range []string{"s3cret", "t0ps3cret", "pw-secret", "sasl-secret"} {
			if strings.Contains(out, secret) {
				t.Fatalf("%q leaked in %s", secret, out)
			}
		}
	}
	if !strings.Contains(c.String(), "mq.example") {
		t.Fatal("host should stay visible for debugging")
	}
}

type qosChannel struct {
	consumeChannel
	prefetch int
}

func (q *qosChannel) Qos(prefetch, size int, global bool) error {
	q.prefetch = prefetch
	return fmt.Errorf("stop here")
}

func TestConcurrencyRaisesPrefetch(t *testing.T) {
	ch := &qosChannel{}
	c := &consumer{channel: ch, cfg: Config{PrefetchCount: 1, DiscardPoison: true}}
	_ = c.ConsumeWithConcurrency(context.Background(), "q", 8, nil)
	if ch.prefetch != 8 {
		t.Fatalf("prefetch = %d, want 8 (concurrency must not be capped by PrefetchCount=1)", ch.prefetch)
	}
	c.cfg.PrefetchCount = 50
	_ = c.ConsumeWithConcurrency(context.Background(), "q", 8, nil)
	if ch.prefetch != 50 {
		t.Fatalf("an explicit larger prefetch must win, got %d", ch.prefetch)
	}
}
