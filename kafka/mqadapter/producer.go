package mqadapter

import (
	"context"
	"fmt"
	"strconv"

	"github.com/IBM/sarama"
	mq "github.com/andywang2011/go-mq"
	"github.com/andywang2011/go-mq/kafka"
)

// kafkaPublisher is the subset of kafka.Producer used by the adapter.
type kafkaPublisher interface {
	SendMessage(ctx context.Context, msg *sarama.ProducerMessage) (partition int32, offset int64, err error)
	Close() error
}

// Producer adapts kafka.Producer to mq.Producer (Publish → SendMessage).
type Producer struct {
	inner kafkaPublisher
}

// NewProducer wraps a kafka.Producer as mq.Producer.
// It returns nil when p is nil.
func NewProducer(p kafka.Producer) *Producer {
	if p == nil {
		return nil
	}
	return &Producer{inner: p}
}

// Publish maps msg to a Sarama ProducerMessage and calls SendMessage.
func (p *Producer) Publish(ctx context.Context, msg mq.Message) error {
	if p == nil || p.inner == nil {
		return fmt.Errorf("kafka mqadapter: producer is nil")
	}
	smsg := &sarama.ProducerMessage{
		Topic: msg.Topic,
		Value: sarama.ByteEncoder(msg.Body),
	}
	if msg.Key != "" {
		smsg.Key = sarama.StringEncoder(msg.Key)
	}
	if msg.SchemaVersion != 0 {
		smsg.Headers = append(smsg.Headers, sarama.RecordHeader{
			Key:   []byte(mq.HeaderSchemaVersion),
			Value: []byte(strconv.Itoa(msg.SchemaVersion)),
		})
	}
	for k, v := range msg.Headers {
		if k == mq.HeaderSchemaVersion && msg.SchemaVersion != 0 {
			continue // the field wins over a hand-set header
		}
		smsg.Headers = append(smsg.Headers, sarama.RecordHeader{
			Key:   []byte(k),
			Value: []byte(v),
		})
	}
	_, _, err := p.inner.SendMessage(ctx, smsg)
	return err
}

// Close closes the underlying Kafka producer.
func (p *Producer) Close() error {
	if p == nil || p.inner == nil {
		return nil
	}
	return p.inner.Close()
}

var _ mq.Producer = (*Producer)(nil)
