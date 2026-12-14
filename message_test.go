package mq_test

import (
	"testing"

	"github.com/andywang2011/go-mq"
)

// S-078: Message carries an explicit payload schema version.
func TestMessageSchemaVersion(t *testing.T) {
	var zero mq.Message
	if zero.SchemaVersion != 0 {
		t.Fatalf("zero value must mean unversioned, got %d", zero.SchemaVersion)
	}
	m := mq.Message{Topic: "t", SchemaVersion: 2}
	if m.SchemaVersion != 2 {
		t.Fatalf("SchemaVersion = %d", m.SchemaVersion)
	}
	if mq.HeaderSchemaVersion == "" {
		t.Fatal("HeaderSchemaVersion must be a non-empty header key")
	}
}

func TestMessageDeliveryZeroOnPublish(t *testing.T) {
	var m mq.Message
	if m.Delivery != (mq.Delivery{}) {
		t.Fatalf("a new message must carry no delivery info: %+v", m.Delivery)
	}
}
