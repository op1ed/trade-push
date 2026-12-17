package aggregate

import (
	"fmt"
	"time"

	"trade-push/protocol"
)

// EntrustKey 标识某个客户在一个交易日内的一笔委托。
type EntrustKey struct {
	BusiDate  string
	ClientID  string
	EntrustNo string
}

type dealGroup struct {
	deals      []*protocol.DealMsgEvent
	ingestedAt time.Time // 组内最早接入时间。任意一笔缺少该时间时为零值。
	backups    []protocol.Backup
}

// groupDeals 解码一个已封窗的批次。每个 busi_id 在该窗口内只计一次。
// records 来自接收循环的待发送队列。
func groupDeals(records []protocol.Record) (map[EntrustKey]*dealGroup, error) {
	groups := make(map[EntrustKey]*dealGroup)
	seen := make(map[string]*dealGroup)

	for _, record := range records {
		deal, err := protocol.DecodeDeal(record.Value)
		if err != nil {
			return nil, fmt.Errorf("解析成交失败（%s/%d/%d）: %w", record.Topic, record.Partition, record.Offset, err)
		}
		if deal.BusiID == "" || deal.BusiDate == "" || deal.ClientID == "" || deal.EntrustNo == "" {
			return nil, fmt.Errorf("成交缺少去重或分组字段（%s/%d/%d）", record.Topic, record.Partition, record.Offset)
		}

		group := seen[deal.BusiID]
		if group == nil {
			key := EntrustKey{BusiDate: deal.BusiDate, ClientID: deal.ClientID, EntrustNo: deal.EntrustNo}
			group = groups[key]
			if group == nil {
				group = &dealGroup{ingestedAt: record.IngestedAt}
				groups[key] = group
			}
			if record.IngestedAt.Before(group.ingestedAt) {
				group.ingestedAt = record.IngestedAt
			}
			group.deals = append(group.deals, deal)
			seen[deal.BusiID] = group
		}
		// 重复成交也关联到代表它的提醒，确认后一起清理 Redis 备份。
		if record.BackupOwner != "" {
			group.backups = append(group.backups, protocol.Backup{Owner: record.BackupOwner, Position: record.Position()})
		}
	}
	return groups, nil
}
