package protocol

import "time"

// Record 保存原始成交消息、Kafka 投递位置和链路计时信息。
type Record struct {
	Topic      string
	Partition  int
	Offset     int64
	Value      []byte
	ReceivedAt time.Time
	IngestedAt time.Time // 接入端首次取到这次投递的时刻，缺失时为零值。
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
