package aggregate

import (
	"fmt"
	"time"

	"trade-push/protocol"
)

const singleReminder = `【成交提醒】您尾号%s的账号成交提醒
证券代码：%s
证券名称：%s
成交方向：%s
成交数量：%s
成交金额：%s
成交价格：%s
成交时间：%s`

const summaryReminder = `【成交汇总提醒】您尾号%s的账号成交提醒
证券代码：%s
证券名称：%s
成交方向：%s
分笔数：%d
成交数量：%s
成交金额：%s
成交均价：%s
成交时间：%s～%s`

// BuildReminder 为 GroupDeals 返回的一组成交生成一条提醒正文。
func BuildReminder(deals []*protocol.DealMsgEvent) (string, error) {
	summary, err := SummarizeDeals(deals)
	if err != nil {
		return "", err
	}

	deal := deals[0]
	var direction string
	switch deal.Direction {
	case "1":
		direction = "买入"
	case "2":
		direction = "卖出"
	default:
		return "", fmt.Errorf("成交 %q 的买卖方向无效", deal.BusiID)
	}

	date, err := time.Parse("20060102", deal.BusiDate)
	if err != nil {
		return "", fmt.Errorf("成交 %q 的交易日无效: %w", deal.BusiID, err)
	}
	firstTime := date.Format(time.DateOnly) + " " + formatClock(summary.FirstBusiTime)

	account := []rune(deal.ClientID)
	if len(account) > 4 {
		account = account[len(account)-4:]
	}
	tail := string(account)

	amount := summary.Amount.String()
	balance := summary.Balance.StringFixed(2)
	price := summary.Price.StringFixed(2)
	if summary.Count == 1 {
		return fmt.Sprintf(singleReminder, tail, deal.StockCode, deal.StockName, direction,
			amount, balance, price, firstTime), nil
	}

	return fmt.Sprintf(summaryReminder, tail, deal.StockCode, deal.StockName, direction,
		summary.Count, amount, balance, price, firstTime, formatClock(summary.LastBusiTime)), nil
}

// 汇总时已校验成交时间为六位 HHmmss。
func formatClock(hhmmss string) string {
	return hhmmss[:2] + ":" + hhmmss[2:4] + ":" + hhmmss[4:]
}
