package protocol

import "time"

// Record 保存原始成交消息、Kafka 投递位置和接收时刻。
type Record struct {
	Topic      string
	Partition  int
	Offset     int64
	Value      []byte
	ReceivedAt time.Time
}

// NewRecord 创建一条原始成交记录并记下当前接收时刻。
func NewRecord(topic string, partition int, offset int64, value []byte) Record {
	return Record{
		Topic:      topic,
		Partition:  partition,
		Offset:     offset,
		Value:      value,
		ReceivedAt: time.Now(),
	}
}
