package aggregate

import (
	"context"
	"time"

	"trade-push/monitor"
	"trade-push/protocol"
)

// Run 串行接收记录，到期时把整窗交给待发送队列。
// 输入关闭后等最后一个窗口到期。发送队列由调用方管理。
func (r *Receiver) Run(ctx context.Context, input <-chan protocol.Record, queue chan<- []protocol.Record, metrics *monitor.Aggregate) error {
	var timer *time.Timer
	var scheduledDeadline time.Time
	windowActive := r.current != nil
	if windowActive {
		metrics.ActiveWindows.Inc()
	}
	defer func() {
		if windowActive {
			metrics.ActiveWindows.Dec()
		}
	}()

	for input != nil || r.current != nil {
		if err := ctx.Err(); err != nil {
			return err
		}

		// 空闲时 timeout 为 nil，收到首笔才启动定时器。
		var timeout <-chan time.Time
		if deadline, active := r.Deadline(); active {
			if timer == nil {
				timer = time.NewTimer(time.Until(deadline))
				defer timer.Stop()
			} else if !deadline.Equal(scheduledDeadline) {
				timer.Reset(time.Until(deadline))
			}
			scheduledDeadline = deadline
			timeout = timer.C
		}

		var batch []protocol.Record
		select {
		case <-ctx.Done():
			return ctx.Err()
		case record, ok := <-input:
			if !ok {
				input = nil
				continue
			}
			batch = r.Add(record)
		case <-timeout:
			scheduledDeadline = time.Time{}
			batch = r.CloseIfDue(time.Now())
		}

		if active := r.current != nil; active != windowActive {
			if active {
				metrics.ActiveWindows.Inc()
			} else {
				metrics.ActiveWindows.Dec()
			}
			windowActive = active
		}
		if batch == nil {
			continue
		}
		if r.aggregateEnabled {
			metrics.SealedWindows.Inc()
		}
		// 队列满时等空位。取消时也能结束等待。
		select {
		case <-ctx.Done():
			return ctx.Err()
		case queue <- batch:
		}
	}
	return nil
}
