package aggregate

import (
	"context"
	"errors"
	"sync"
	"time"

	"trade-push/monitor"
	"trade-push/protocol"
)

// PipelineConfig 配置一个聚合单元的窗口和缓冲。
type PipelineConfig struct {
	WindowDuration      time.Duration
	AggregateEnabled    bool
	InputCapacity       int // 缓存的原始记录条数
	WindowQueueCapacity int // 缓存的待发送批次数
}

// RunPipeline 运行一个聚合单元的读取、开窗和发送流程。
// read 持续向输入通道写入原始记录，返回后由 RunPipeline 关闭该通道。
// read 和 publish 都需要在 ctx 取消后及时返回。
func RunPipeline(
	ctx context.Context,
	config PipelineConfig,
	read func(ctx context.Context, input chan<- protocol.Record) error,
	publish PublishBatch,
	metrics *monitor.Aggregate,
) error {
	if config.InputCapacity < 0 || config.WindowQueueCapacity < 0 {
		return errors.New("通道容量不能为负数")
	}
	if read == nil {
		return errors.New("缺少成交读取函数")
	}
	if publish == nil {
		return errors.New("缺少提醒发送函数")
	}
	receiver, err := NewReceiver(config.WindowDuration, config.AggregateEnabled)
	if err != nil {
		return err
	}

	input := make(chan protocol.Record, config.InputCapacity)
	queue := make(chan []protocol.Record, config.WindowQueueCapacity)
	untrack := metrics.TrackWindowQueue(queue)
	defer untrack()
	runCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)

	var workers sync.WaitGroup
	workers.Go(func() {
		defer close(input)
		if err := read(runCtx, input); err != nil {
			stop(err)
		}
	})
	workers.Go(func() {
		defer close(queue)
		if err := receiver.Run(runCtx, input, queue, metrics); err != nil {
			stop(err)
		}
	})

	if err := RunSender(runCtx, queue, publish, metrics); err != nil {
		stop(err)
	}
	workers.Wait()
	return context.Cause(runCtx)
}
