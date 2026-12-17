package protocol

import "encoding/json"

// ReminderEvent 是发送到下游 Kafka 的一条委托提醒。
type ReminderEvent struct {
	BusiDate  string `json:"busi_date"`
	ClientID  string `json:"client_id"`
	EntrustNo string `json:"entrust_no"`
	Body      string `json:"body"`
}

func (r ReminderEvent) Encode() ([]byte, error) {
	return json.Marshal(r)
}
