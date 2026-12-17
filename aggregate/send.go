package aggregate

import (
	"context"
	"errors"
	"fmt"

	"trade-push/protocol"
)

// PublishBatch 处理一批提醒。records 保留这批成交的原始投递位置。
// 返回 nil 后发送循环才会继续处理下一批。
// 实现需要在 ctx 取消后及时返回。
type PublishBatch func(ctx context.Context, records []protocol.Record, reminders map[EntrustKey]string) error

// RunSender 按队列顺序处理已封窗的批次，队列关闭后退出。
func RunSender(ctx context.Context, queue <-chan []protocol.Record, publish PublishBatch) error {
	if publish == nil {
		return errors.New("缺少提醒发送函数")
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case records, ok := <-queue:
			if !ok {
				return nil
			}
			if len(records) == 0 {
				continue
			}

			reminders, err := buildBatchReminders(records)
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := publish(ctx, records, reminders); err != nil {
				return fmt.Errorf("发送批次提醒: %w", err)
			}
		}
	}
}

func buildBatchReminders(records []protocol.Record) (map[EntrustKey]string, error) {
	groups, err := GroupDeals(records)
	if err != nil {
		return nil, err
	}

	reminders := make(map[EntrustKey]string, len(groups))
	for key, deals := range groups {
		body, err := BuildReminder(deals)
		if err != nil {
			return nil, err
		}
		reminders[key] = body
	}
	return reminders, nil
}
