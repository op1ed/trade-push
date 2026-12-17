package mock

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/segmentio/kafka-go"
)

// SendManual 发送同一委托的固定分笔，便于手工核对汇总结果。
func SendManual(ctx context.Context, writer *kafka.Writer, source Source, pieces int, gap time.Duration) error {
	if pieces <= 0 || gap < 0 {
		return errors.New("分笔数必须大于 0，分笔间隔不能为负数")
	}
	g := newGenerator()
	order := g.openOrder(time.Now(), source)
	log.Printf("手动发送 topic=%s 交易日=%s 委托号=%s 证券=%s 来源=%s 笔数=%d",
		writer.Topic, order.deal.BusiDate, order.deal.EntrustNo, order.deal.StockName, order.source, pieces)
	for i := range pieces {
		if i > 0 && gap > 0 {
			timer := time.NewTimer(gap)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// 首三笔分别为 100 股 10 元、200 股 11 元、300 股 12 元。
		message, err := g.message(order, time.Now(), int64(i%5+1)*100, 1000+int64(i%5)*100)
		if err != nil {
			return err
		}
		if err := writer.WriteMessages(ctx, message); err != nil {
			return fmt.Errorf("委托 %s 的第 %d 笔成交写入失败: %w", order.deal.EntrustNo, i+1, err)
		}
		fmt.Println(string(message.Value))
	}
	return nil
}

// SendAuto 按原始成交条数控制发送速率。count 为 0 时一直发送到退出。
func SendAuto(ctx context.Context, writer *kafka.Writer, source Source, tps int, count int64) error {
	if tps <= 0 || count < 0 {
		return errors.New("TPS 必须大于 0，总条数不能为负数")
	}
	// 低速逐条发，较高 TPS 按约 50ms 的小批发送。
	batchSize := min(200, max(1, tps/20))
	interval := time.Duration(batchSize) * time.Second / time.Duration(tps)
	if interval <= 0 {
		return errors.New("TPS 超出定时器支持的范围")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	g := newGenerator()
	var current order
	var remaining int
	var confirmed, lastCount int64
	start := time.Now()
	lastReport := start
	log.Printf("自动发送 topic=%s 目标TPS=%d 来源=%s", writer.Topic, tps, source)
	defer func() {
		log.Printf("发送结束 已确认=%d 平均TPS=%.1f", confirmed, float64(confirmed)/time.Since(start).Seconds())
	}()

	for count == 0 || confirmed < count {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		size := int64(batchSize)
		if count > 0 {
			size = min(size, count-confirmed)
		}
		messages := make([]kafka.Message, 0, size)
		for range size {
			now := time.Now()
			if remaining == 0 {
				current = g.openOrder(now, source)
				remaining = 1
				if rand.IntN(2) == 0 {
					remaining = 2 + rand.IntN(4)
				}
			}
			shares := int64(1+rand.IntN(20)) * 100
			priceCents := current.baseCents + int64(rand.IntN(21)-10)
			message, err := g.message(current, now, shares, priceCents)
			if err != nil {
				return err
			}
			messages = append(messages, message)
			remaining--
		}
		if err := writer.WriteMessages(ctx, messages...); err != nil {
			var outcomes kafka.WriteErrors
			if errors.As(err, &outcomes) && len(outcomes) == len(messages) {
				for _, outcome := range outcomes {
					if outcome == nil {
						confirmed++
					}
				}
			}
			return fmt.Errorf("写入自动生成的成交: %w", err)
		}
		confirmed += size
		if now := time.Now(); now.Sub(lastReport) >= time.Second {
			log.Printf("已确认=%d 实际TPS=%.1f", confirmed, float64(confirmed-lastCount)/now.Sub(lastReport).Seconds())
			lastReport, lastCount = now, confirmed
		}
	}
	return nil
}
