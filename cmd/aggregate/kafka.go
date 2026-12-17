package main

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"trade-push/aggregate"
	"trade-push/kafkautil"
	"trade-push/monitor"
	"trade-push/protocol"
)

func runKafkaAggregate(
	ctx context.Context,
	group kafka.ConsumerGroupConfig,
	readerQueue int,
	config aggregate.PipelineConfig,
	outputTopic string,
	registry *prometheus.Registry,
) error {
	writer := kafkautil.NewRetryWriter(ctx, group.Brokers, outputTopic, registry, "publish", nil)
	defer writer.Close()
	metrics := monitor.NewAggregate(registry)

	handle := func(partitionCtx context.Context, reader *kafka.Reader, commit func(int64) error) error {
		read := func(ctx context.Context, input chan<- protocol.Record) error {
			return kafkautil.ReadPartition(ctx, reader, input)
		}
		publish := func(ctx context.Context, records []protocol.Record, reminders map[aggregate.EntrustKey]aggregate.Reminder) error {
			if err := aggregate.WriteReminders(ctx, writer, records, reminders); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return commit(records[len(records)-1].Offset + 1)
		}
		return aggregate.RunPipeline(partitionCtx, config, read, publish, metrics)
	}
	return kafkautil.RunGroup(ctx, group, readerQueue, handle)
}
