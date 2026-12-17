package main

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"trade-push/ingest"
	"trade-push/kafkautil"
	"trade-push/protocol"
)

func runKafkaIngest(
	ctx context.Context,
	group kafka.ConsumerGroupConfig,
	batchWait time.Duration,
	batchSize int,
	readerQueue int,
	internalTopic string,
) error {
	writer := kafkautil.NewSyncWriter(group.Brokers, internalTopic)
	defer writer.Close()

	handoff := func(ctx context.Context, records []protocol.Record) error {
		messages := make([]kafka.Message, 0, len(records))
		for _, record := range records {
			key, err := protocol.DealRouteKey(record.Value)
			if err != nil {
				return fmt.Errorf("提取路由键（%s/%d/%d）: %w", record.Topic, record.Partition, record.Offset, err)
			}
			messages = append(messages, kafka.Message{Key: key, Value: record.Value})
		}
		if err := writer.WriteMessages(ctx, messages...); err != nil {
			return fmt.Errorf("写入内部成交 Topic: %w", err)
		}
		return nil
	}

	return ingest.Run(ctx, group, batchWait, batchSize, readerQueue, handoff)
}
