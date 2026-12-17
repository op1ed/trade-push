package main

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"trade-push/ingest"
	"trade-push/kafkautil"
	"trade-push/monitor"
	"trade-push/protocol"
)

func runKafkaIngest(
	ctx context.Context,
	group kafka.ConsumerGroupConfig,
	batchWait time.Duration,
	batchSize int,
	readerQueue int,
	internalTopic string,
	registry *prometheus.Registry,
) error {
	writer := kafkautil.NewRetryWriter(ctx, group.Brokers, internalTopic, registry, "dispatch", nil)
	defer writer.Close()

	handoff := func(ctx context.Context, records []protocol.Record) error {
		messages := make([]kafka.Message, 0, len(records))
		for _, record := range records {
			key, err := protocol.DealRouteKey(record.Value)
			if err != nil {
				return fmt.Errorf("提取路由键（%s/%d/%d）: %w", record.Topic, record.Partition, record.Offset, err)
			}
			messages = append(messages, kafka.Message{
				Key:     key,
				Value:   record.Value,
				Headers: kafkautil.IngestTimeHeaders(record.ReceivedAt),
			})
		}
		return writer.SendBatch(ctx, records, messages...)
	}

	return ingest.Run(ctx, group, batchWait, batchSize, readerQueue, monitor.NewReceivedCounter(registry), handoff)
}
