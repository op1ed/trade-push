package display

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"trade-push/kafkautil"
	"trade-push/monitor"
	"trade-push/protocol"
)

// Consume 独立消费提醒。入库成功后才提交对应的 Kafka Offset。
func Consume(ctx context.Context, group kafka.ConsumerGroupConfig, queueCapacity int, store *Store, stats *monitor.Display) error {
	return kafkautil.RunGroup(ctx, group, queueCapacity, func(ctx context.Context, reader *kafka.Reader, commit func(int64) error) error {
		for {
			message, err := reader.FetchMessage(ctx)
			if err != nil {
				return fmt.Errorf("读取提醒: %w", err)
			}
			if err := saveMessage(ctx, store, stats, message); err != nil {
				return err
			}
			if err := commit(message.Offset + 1); err != nil {
				return err
			}
		}
	})
}

func saveMessage(ctx context.Context, store *Store, stats *monitor.Display, message kafka.Message) error {
	reminder, err := protocol.DecodeReminder(message.Value)
	if err != nil {
		stats.Results.WithLabelValues("invalid").Inc()
		log.Printf("跳过无效提醒 topic=%s partition=%d offset=%d 错误=%v", message.Topic, message.Partition, message.Offset, err)
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	source := protocol.Position{Topic: message.Topic, Partition: message.Partition, Offset: message.Offset}
	inserted, err := store.Save(ctx, source, reminder)
	if err != nil {
		stats.Results.WithLabelValues("error").Inc()
		return fmt.Errorf("保存提醒（%s/%d/%d）: %w", source.Topic, source.Partition, source.Offset, err)
	}
	if inserted {
		stats.ObserveAvailable(kafkautil.ReadGenerateTime(message.Headers), time.Now())
	} else {
		stats.Results.WithLabelValues("replay").Inc()
	}
	return nil
}
