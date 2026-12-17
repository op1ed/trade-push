package aggregate

import (
	"fmt"

	"trade-push/protocol"
)

// EntrustKey 标识某个客户在一个交易日内的一笔委托。
type EntrustKey struct {
	BusiDate  string
	ClientID  string
	EntrustNo string
}

// GroupDeals 解码一个已封窗的批次。每个 busi_id 在该窗口内只计一次。
// records 来自接收循环的待发送队列。
func GroupDeals(records []protocol.Record) (map[EntrustKey][]*protocol.DealMsgEvent, error) {
	groups := make(map[EntrustKey][]*protocol.DealMsgEvent)
	seen := make(map[string]struct{})

	for _, record := range records {
		deal, err := protocol.DecodeDeal(record.Value)
		if err != nil {
			return nil, fmt.Errorf("解析成交失败（%s/%d/%d）: %w", record.Topic, record.Partition, record.Offset, err)
		}
		if deal.BusiID == "" || deal.BusiDate == "" || deal.ClientID == "" || deal.EntrustNo == "" {
			return nil, fmt.Errorf("成交缺少去重或分组字段（%s/%d/%d）", record.Topic, record.Partition, record.Offset)
		}

		if _, exists := seen[deal.BusiID]; exists {
			continue
		}
		seen[deal.BusiID] = struct{}{}

		key := EntrustKey{
			BusiDate:  deal.BusiDate,
			ClientID:  deal.ClientID,
			EntrustNo: deal.EntrustNo,
		}
		groups[key] = append(groups[key], deal)
	}
	return groups, nil
}
