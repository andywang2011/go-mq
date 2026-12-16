# go-mq/kafka

Thin, testable Kafka client for Go services, built on [IBM Sarama](https://github.com/IBM/sarama).

## Install

```bash
go get github.com/andywang2011/go-mq/kafka@latest
```

## Quick start

```go
cfg := kafka.Config{Brokers: []string{"127.0.0.1:9092"}}
pc := kafka.ProducerConfigDefault()

p, err := kafka.NewAsyncProducer(ctx, cfg, pc)
if err != nil {
	// handle
}
defer p.Close()

_, _, err = p.SendMessage(ctx, &sarama.ProducerMessage{
	Topic: "orders",
	Key:   sarama.StringEncoder("user-1"),
	Value: sarama.ByteEncoder([]byte(`{"id":1}`)),
})
```

**Failed messages.** Configure a DLQ (`NewConsumerWithDLQ` + `ConsumerConfig.DLQTopic`) in production. Without one, a
message that still fails after `MaxRetries` is not committed and blocks its partition; set
`ConsumerConfig.DropPoisonWithoutDLQ` only if losing such messages is acceptable.

## Examples

```bash
export KAFKA_BROKERS=127.0.0.1:9092
cd go-kafka/examples/producer && go run .
cd go-kafka/examples/consumer && go run .
```

## License

MIT — see [LICENSE](../LICENSE).
