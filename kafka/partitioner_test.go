package kafka

import (
	"testing"

	"github.com/IBM/sarama"
)

// S-078: the default partitioner must route by message key so per-key ordering holds.
func TestApplyProducer_keyedMessagesStickToOnePartition(t *testing.T) {
	pc := ProducerConfigDefault()
	sc := sarama.NewConfig()
	if err := pc.applyProducer(sc); err != nil {
		t.Fatal(err)
	}
	part := sc.Producer.Partitioner("orders")
	msg := &sarama.ProducerMessage{Topic: "orders", Key: sarama.StringEncoder("user-1")}
	first, err := part.Partition(msg, 12)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 200; i++ {
		got, err := part.Partition(msg, 12)
		if err != nil {
			t.Fatal(err)
		}
		if got != first {
			t.Fatalf("same key went to partitions %d and %d (call %d): default partitioner ignores Key", first, got, i)
		}
	}
	if !part.RequiresConsistency() {
		t.Fatal("key-based partitioner must require consistency")
	}
}

func TestApplyProducer_differentKeysSpread(t *testing.T) {
	pc := ProducerConfigDefault()
	sc := sarama.NewConfig()
	if err := pc.applyProducer(sc); err != nil {
		t.Fatal(err)
	}
	part := sc.Producer.Partitioner("orders")
	seen := map[int32]bool{}
	for _, k := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"} {
		p, err := part.Partition(&sarama.ProducerMessage{Topic: "orders", Key: sarama.StringEncoder(k)}, 12)
		if err != nil {
			t.Fatal(err)
		}
		seen[p] = true
	}
	if len(seen) < 2 {
		t.Fatalf("12 keys landed on %d partition(s)", len(seen))
	}
}
