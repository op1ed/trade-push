package kafkautil

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/segmentio/kafka-go"

	"trade-push/protocol"
)

// ReadPartition 把单个 Kafka 分区的原始消息写入 output。
// 调用方提供已设置起始 Offset 的 Reader，并负责关闭 output。
func ReadPartition(ctx context.Context, reader *kafka.Reader, output chan<- protocol.Record) error {
	if output == nil {
		return errors.New("缺少记录输出通道")
	}

	if reader == nil || reader.Config().GroupID != "" {
		return errors.New("需要单分区 Kafka Reader")
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		message, err := reader.FetchMessage(ctx)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("读取 Kafka 分区: %w", err)
		}

		record := protocol.NewRecord(message.Topic, message.Partition, message.Offset, message.Value)
		record.IngestedAt = readIngestTime(message.Headers)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case output <- record:
		}
	}
}
