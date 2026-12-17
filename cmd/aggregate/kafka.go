package main

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"trade-push/aggregate"
	"trade-push/kafkautil"
	"trade-push/protocol"
)

func runKafkaAggregate(
	ctx context.Context,
	group kafka.ConsumerGroupConfig,
	readerQueue int,
	config aggregate.PipelineConfig,
	outputTopic string,
) error {
	writer := &kafka.Writer{
		Addr:         kafka.TCP(group.Brokers...),
		Topic:        outputTopic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		MaxAttempts:  3,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
	defer writer.Close()

	handle := func(partitionCtx context.Context, reader *kafka.Reader, commit func(int64) error) error {
		read := func(ctx context.Context, input chan<- protocol.Record) error {
			return kafkautil.ReadPartition(ctx, reader, input)
		}
		publish := func(ctx context.Context, records []protocol.Record, reminders map[aggregate.EntrustKey]string) error {
			if err := writeReminders(ctx, writer, reminders); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return commit(records[len(records)-1].Offset + 1)
		}
		return aggregate.RunPipeline(partitionCtx, config, read, publish)
	}
	return kafkautil.RunGroup(ctx, group, readerQueue, handle)
}

func writeReminders(ctx context.Context, writer *kafka.Writer, reminders map[aggregate.EntrustKey]string) error {
	messages := make([]kafka.Message, 0, len(reminders))
	for key, body := range reminders {
		event := protocol.ReminderEvent{
			BusiDate:  key.BusiDate,
			ClientID:  key.ClientID,
			EntrustNo: key.EntrustNo,
			Body:      body,
		}
		value, err := event.Encode()
		if err != nil {
			return fmt.Errorf("编码提醒: %w", err)
		}
		messages = append(messages, kafka.Message{
			Key:   []byte(key.BusiDate + ":" + key.EntrustNo),
			Value: value,
		})
	}
	if err := writer.WriteMessages(ctx, messages...); err != nil {
		return fmt.Errorf("写入提醒 Topic: %w", err)
	}
	return nil
}
