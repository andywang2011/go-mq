package mqadapter

import (
	"context"
	"errors"
	"testing"
	"time"

	mq "github.com/andywang2011/go-mq"
)

type dropPublisher struct{ published int }

func (p *dropPublisher) Publish(string, []byte) error { p.published++; return nil }
func (p *dropPublisher) Stop()                        {}

func TestSchemaVersionIsRefused(t *testing.T) {
	pub := &dropPublisher{}
	err := (&Producer{inner: pub}).Publish(context.Background(), mq.Message{Topic: "t", SchemaVersion: 2})
	if !errors.Is(err, ErrUnsupported) || pub.published != 0 {
		t.Fatalf("err=%v published=%d", err, pub.published)
	}
}

func TestNilHandlerErrorIsShared(t *testing.T) {
	if !errors.Is(ErrNilHandler, mq.ErrNilHandler) {
		t.Fatal("ErrNilHandler must be mq.ErrNilHandler")
	}
}

func (d *dropPublisher) DeferredPublish(string, time.Duration, []byte) error { return nil }
func (d *dropPublisher) MultiPublish(string, [][]byte) error                 { return nil }
