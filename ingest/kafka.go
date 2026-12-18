package ingest

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"trade-push/kafkautil"
	"trade-push/protocol"
)

// Handoff 发送同一分区的一批消息并处理失败项，返回 nil 表示可以提交本批 Offset。
// 不同分区可并发调用。实现需要在 ctx 取消后及时返回。
type Handoff func(ctx context.Context, batch []protocol.Record) error

// Run 加入上游消费组，为每个分配到的分区启动独立的接入循环。
// 每批从首条消息开始计时，到达 batchWait 或攒满 batchSize 条就交接。
// queueCapacity 是每个分区的 Reader 预读队列容量。
func Run(
	ctx context.Context,
	config kafka.ConsumerGroupConfig,
	batchWait time.Duration,
	batchSize int,
	queueCapacity int,
	received prometheus.Counter,
	handoff Handoff,
) error {
	if batchWait <= 0 {
		return errors.New("组批等待时间必须大于 0")
	}
	if batchSize <= 0 {
		return errors.New("每批条数上限必须大于 0")
	}
	if handoff == nil {
		return errors.New("缺少下游交接函数")
	}

	return kafkautil.RunGroup(ctx, config, queueCapacity, func(ctx context.Context, reader *kafka.Reader, commit func(int64) error) error {
		return consumePartition(ctx, reader, batchWait, batchSize, received, handoff, commit)
	})
}

func consumePartition(
	ctx context.Context,
	reader *kafka.Reader,
	batchWait time.Duration,
	batchSize int,
	received prometheus.Counter,
	handoff Handoff,
	commit func(nextOffset int64) error,
) error {
	for {
		batch, err := readBatch(ctx, reader, batchWait, batchSize, received)
		if err != nil {
			return fmt.Errorf("读取消息: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		// 等待本批首发和失败分流期间，Reader 仍可向自己的队列预读。
		nextOffset := batch[len(batch)-1].Offset + 1
		if err := handoff(ctx, batch); err != nil {
			return fmt.Errorf("交接批次: %w", err)
		}
		if err := commit(nextOffset); err != nil {
			if !errors.Is(err, kafkautil.ErrCommitRetriesExhausted) {
				return err
			}
			// 本批已交接。同一分区下一批提交成功时会一并推进进度。
			log.Printf("上游 Offset 暂未确认，继续消费 topic=%s partition=%d 错误=%v", batch[0].Topic, batch[0].Partition, err)
		}
	}
}
