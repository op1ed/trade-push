package ingest

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"trade-push/protocol"
)

func readBatch(ctx context.Context, reader *kafka.Reader, maxWait time.Duration, batchSize int, received prometheus.Counter) ([]protocol.Record, error) {
	first, err := reader.FetchMessage(ctx)
	if err != nil {
		return nil, err
	}

	firstRecord := protocol.NewRecord(first.Topic, first.Partition, first.Offset, first.Value)
	received.Inc()
	batch := []protocol.Record{firstRecord}
	// 空闲时等首笔，收到首笔后才开始计算本批的等待时间。
	batchCtx, cancel := context.WithDeadline(ctx, firstRecord.ReceivedAt.Add(maxWait))
	defer cancel()

	for len(batch) < batchSize && batchCtx.Err() == nil {
		msg, err := reader.FetchMessage(batchCtx)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				break
			}
			return nil, err
		}
		batch = append(batch, protocol.NewRecord(msg.Topic, msg.Partition, msg.Offset, msg.Value))
		received.Inc()
	}
	return batch, nil
}
