package aggregate

import (
	"errors"
	"fmt"
	"time"

	"github.com/shopspring/decimal"

	"trade-push/protocol"
)

// Summary 是同一委托在一个窗口内的成交汇总。
type Summary struct {
	Count         int
	Amount        decimal.Decimal
	Balance       decimal.Decimal
	Price         decimal.Decimal // 单笔取原价，多笔取保留两位小数的成交均价
	FirstBusiTime string          // HHmmss
	LastBusiTime  string          // HHmmss
}

// SummarizeDeals 计算 GroupDeals 返回的某一组成交。
func SummarizeDeals(deals []*protocol.DealMsgEvent) (Summary, error) {
	if len(deals) == 0 {
		return Summary{}, errors.New("成交分组为空")
	}

	summary := Summary{Count: len(deals)}
	for index, deal := range deals {
		if deal == nil {
			return Summary{}, fmt.Errorf("第 %d 笔成交为空", index+1)
		}
		amount, err := decimal.NewFromString(deal.Amount)
		if err != nil {
			return Summary{}, fmt.Errorf("成交 %q 的数量无效: %w", deal.BusiID, err)
		}
		balance, err := decimal.NewFromString(deal.Balance)
		if err != nil {
			return Summary{}, fmt.Errorf("成交 %q 的金额无效: %w", deal.BusiID, err)
		}
		if _, err := time.Parse("150405", deal.BusiTime); err != nil || len(deal.BusiTime) != 6 {
			return Summary{}, fmt.Errorf("成交 %q 的业务时间应为有效的 HHmmss", deal.BusiID)
		}
		summary.Amount = summary.Amount.Add(amount)
		summary.Balance = summary.Balance.Add(balance)

		// 组内成交在同一个交易日，六位 HHmmss 可以直接按字符串比较。
		if summary.FirstBusiTime == "" || deal.BusiTime < summary.FirstBusiTime {
			summary.FirstBusiTime = deal.BusiTime
		}
		if deal.BusiTime > summary.LastBusiTime {
			summary.LastBusiTime = deal.BusiTime
		}
	}

	if summary.Count == 1 {
		deal := deals[0]
		price, err := decimal.NewFromString(deal.Price)
		if err != nil {
			return Summary{}, fmt.Errorf("成交 %q 的价格无效: %w", deal.BusiID, err)
		}
		summary.Price = price
		return summary, nil
	}

	if summary.Amount.IsZero() {
		return Summary{}, errors.New("总成交数量为零，无法计算均价")
	}
	summary.Price = summary.Balance.DivRound(summary.Amount, 2)
	return summary, nil
}
