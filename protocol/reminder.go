package protocol

import (
	"encoding/json"
	"errors"
	"time"
)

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

func DecodeReminder(data []byte) (ReminderEvent, error) {
	var reminder ReminderEvent
	if err := json.Unmarshal(data, &reminder); err != nil {
		return ReminderEvent{}, err
	}
	if _, err := time.Parse("20060102", reminder.BusiDate); err != nil {
		return ReminderEvent{}, errors.New("提醒交易日无效")
	}
	if reminder.ClientID == "" || reminder.EntrustNo == "" || reminder.Body == "" {
		return ReminderEvent{}, errors.New("提醒缺少客户号、委托号或正文")
	}
	return reminder, nil
}
