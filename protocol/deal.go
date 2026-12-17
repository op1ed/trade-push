package protocol

import (
	"encoding/json"
	"errors"
)

// DealMsgEvent 表示一笔成交。数量、价格和金额用十进制字符串传输。
type DealMsgEvent struct {
	ClientID   string `json:"client_id"`   // 客户号
	StockCode  string `json:"stock_code"`  // 股票代码
	StockName  string `json:"stock_name"`  // 股票名称
	Direction  string `json:"direction"`   // 1 买入，2 卖出
	Amount     string `json:"amount"`      // 成交数量
	Price      string `json:"price"`       // 成交价格
	Balance    string `json:"balance"`     // 成交金额
	BusiDate   string `json:"busi_date"`   // 交易日，例如 20261209
	BusiTime   string `json:"busi_time"`   // 成交时间，例如 130956
	EntrustNo  string `json:"entrust_no"`  // 委托编号
	BusiID     string `json:"busi_id"`     // 成交唯一标识
	ClientName string `json:"client_name"` // 客户姓名
}

// Encode 将一笔成交编码成可发送的 JSON 消息体。
func (d DealMsgEvent) Encode() ([]byte, error) {
	return json.Marshal(d)
}

// DecodeDeal 从 JSON 消息体解析一笔成交。
func DecodeDeal(data []byte) (*DealMsgEvent, error) {
	var deal *DealMsgEvent
	if err := json.Unmarshal(data, &deal); err != nil {
		return nil, err
	}
	if deal == nil {
		return nil, errors.New("成交消息不能为 null")
	}
	return deal, nil
}

// DealRouteKey 从原始成交中提取用于重分区的交易日和委托编号。
func DealRouteKey(data []byte) ([]byte, error) {
	var route struct {
		BusiDate  string `json:"busi_date"`
		EntrustNo string `json:"entrust_no"`
	}
	if err := json.Unmarshal(data, &route); err != nil {
		return nil, err
	}
	if route.BusiDate == "" || route.EntrustNo == "" {
		return nil, errors.New("缺少交易日或委托编号")
	}

	// 用两个独立的数组元素保留字段边界。
	return json.Marshal([2]string{route.BusiDate, route.EntrustNo})
}
