package kafkautil

import (
	"context"
	"errors"
	"fmt"

	"github.com/segmentio/kafka-go"
)

// PartitionHandler 处理一个分区。失去分区归属时 ctx 会结束。
// commit 接收下一条要消费的 Offset，由处理函数在本批处理完成后调用。
type PartitionHandler func(ctx context.Context, reader *kafka.Reader, commit func(nextOffset int64) error) error

// RunGroup 加入消费组，为每个分配到的分区创建 Reader 并运行处理函数。
func RunGroup(ctx context.Context, config kafka.ConsumerGroupConfig, queueCapacity int, handle PartitionHandler) error {
	if queueCapacity <= 0 {
		return errors.New("预读队列容量必须大于 0")
	}
	if handle == nil {
		return errors.New("缺少分区处理函数")
	}

	group, err := kafka.NewConsumerGroup(config)
	if err != nil {
		return err
	}
	defer group.Close()

	runCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	for {
		generation, err := group.Next(runCtx)
		if cause := context.Cause(runCtx); cause != nil {
			return cause
		}
		if err != nil {
			return err
		}

		for topic, partitions := range generation.Assignments {
			for _, partition := range partitions {
				generation.Start(func(partitionCtx context.Context) {
					err := runPartition(partitionCtx, config, generation, topic, partition, queueCapacity, handle)
					if err != nil && partitionCtx.Err() == nil && !errors.Is(err, kafka.ErrGenerationEnded) {
						stop(fmt.Errorf("处理分区 %s/%d: %w", topic, partition.ID, err))
					}
				})
			}
		}
	}
}

func runPartition(
	ctx context.Context,
	config kafka.ConsumerGroupConfig,
	generation *kafka.Generation,
	topic string,
	partition kafka.PartitionAssignment,
	queueCapacity int,
	handle PartitionHandler,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:       config.Brokers,
		Dialer:        config.Dialer,
		Topic:         topic,
		Partition:     partition.ID,
		MinBytes:      1,
		QueueCapacity: queueCapacity,
	})
	defer reader.Close()

	if err := reader.SetOffset(partition.Offset); err != nil {
		return fmt.Errorf("设置起始 Offset %d: %w", partition.Offset, err)
	}

	commit := func(nextOffset int64) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := generation.CommitOffsets(map[string]map[int]int64{
			topic: {partition.ID: nextOffset},
		})
		if errors.Is(err, kafka.RebalanceInProgress) ||
			errors.Is(err, kafka.IllegalGeneration) ||
			errors.Is(err, kafka.UnknownMemberId) {
			return kafka.ErrGenerationEnded
		}
		if err != nil {
			return fmt.Errorf("提交 Offset %d: %w", nextOffset, err)
		}
		return nil
	}

	return handle(ctx, reader, commit)
}
