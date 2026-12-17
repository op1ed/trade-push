package aggregate

import (
	"context"
	"fmt"

	"github.com/segmentio/kafka-go"

	"trade-push/kafkautil"
	"trade-push/protocol"
)

// WriteReminders 将窗口生成的提醒写入下游 Kafka。
func WriteReminders(ctx context.Context, writer *kafkautil.RetryWriter, records []protocol.Record, reminders map[EntrustKey]Reminder) error {
	messages := make([]kafka.Message, 0, len(reminders))
	for key, reminder := range reminders {
		event := protocol.ReminderEvent{
			BusiDate:  key.BusiDate,
			ClientID:  key.ClientID,
			EntrustNo: key.EntrustNo,
			Body:      reminder.Body,
		}
		value, err := event.Encode()
		if err != nil {
			return fmt.Errorf("编码提醒: %w", err)
		}
		messages = append(messages, kafka.Message{
			Key:        []byte(key.BusiDate + ":" + key.EntrustNo),
			Value:      value,
			Headers:    append(kafkautil.IngestTimeHeaders(reminder.IngestedAt), kafkautil.GenerateTimeHeaders(reminder.GeneratedAt)...),
			WriterData: reminder.Backups,
		})
	}
	return writer.SendBatch(ctx, records, messages...)
}
