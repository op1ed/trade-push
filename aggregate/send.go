package aggregate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"trade-push/monitor"
	"trade-push/protocol"
)

// Reminder 保存待发布的提醒正文及该组最早接入时间。
type Reminder struct {
	Body        string
	IngestedAt  time.Time
	GeneratedAt time.Time
	Backups     []protocol.Backup
}

// PublishBatch 处理一批提醒。records 保留这批成交的原始投递位置。
// 返回 nil 后发送循环才会继续处理下一批。
// 实现需要在 ctx 取消后及时返回。
type PublishBatch func(ctx context.Context, records []protocol.Record, reminders map[EntrustKey]Reminder) error

// RunSender 按队列顺序处理已封窗的批次，队列关闭后退出。
func RunSender(ctx context.Context, queue <-chan []protocol.Record, publish PublishBatch, metrics *monitor.Aggregate) error {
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

			reminders, err := buildBatchReminders(records, metrics)
			if err != nil {
				metrics.GenerationFailedBatches.Inc()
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

func buildBatchReminders(records []protocol.Record, metrics *monitor.Aggregate) (map[EntrustKey]Reminder, error) {
	groups, err := groupDeals(records)
	if err != nil {
		return nil, err
	}

	reminders := make(map[EntrustKey]Reminder, len(groups))
	var effective int
	for key, group := range groups {
		body, err := BuildReminder(group.deals)
		if err != nil {
			// 生成失败会结束整批，已生成的正文也不会交给发布端。
			metrics.Generated.WithLabelValues("error").Add(float64(len(groups)))
			return nil, err
		}
		reminders[key] = Reminder{Body: body, IngestedAt: group.ingestedAt, GeneratedAt: time.Now(), Backups: group.backups}
		effective += len(group.deals)
	}
	for _, reminder := range reminders {
		metrics.ObserveGenerate(reminder.IngestedAt, reminder.GeneratedAt)
	}
	metrics.EffectiveDeals.Add(float64(effective))
	metrics.Duplicates.Add(float64(len(records) - effective))
	metrics.Generated.WithLabelValues("success").Add(float64(len(reminders)))
	return reminders, nil
}
