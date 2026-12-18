package kafkautil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	commitAttempts   = 3
	commitRetryDelay = 200 * time.Millisecond
)

// ErrCommitRetriesExhausted 表示可重试的 Offset 提交错误已达到尝试上限。
var ErrCommitRetriesExhausted = errors.New("Offset 提交重试耗尽")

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
		QueueCapacity: queueCapacity,
	})
	defer reader.Close()

	if err := reader.SetOffset(partition.Offset); err != nil {
		return fmt.Errorf("设置起始 Offset %d: %w", partition.Offset, err)
	}

	commit := func(nextOffset int64) error {
		return commitOffset(ctx, generation, topic, partition.ID, nextOffset)
	}

	return handle(ctx, reader, commit)
}

func commitOffset(ctx context.Context, generation *kafka.Generation, topic string, partition int, nextOffset int64) error {
	offsets := map[string]map[int]int64{topic: {partition: nextOffset}}
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		err := generation.CommitOffsets(offsets)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, kafka.RebalanceInProgress) ||
			errors.Is(err, kafka.IllegalGeneration) ||
			errors.Is(err, kafka.UnknownMemberId) ||
			errors.Is(err, kafka.NotCoordinatorForGroup) {
			return kafka.ErrGenerationEnded
		}
		if !retryableCommitError(err) {
			return fmt.Errorf("提交 Offset %d 失败（尝试 %d 次）: %w", nextOffset, attempt, err)
		}
		if attempt == commitAttempts {
			return fmt.Errorf("%w（Offset %d，尝试 %d 次）: %w", ErrCommitRetriesExhausted, nextOffset, attempt, err)
		}

		timer := time.NewTimer(commitRetryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func retryableCommitError(err error) bool {
	var brokerErr kafka.Error
	if errors.As(err, &brokerErr) {
		return brokerErr.Temporary()
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) && networkErr.Timeout()
}
