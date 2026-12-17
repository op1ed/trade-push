package protocol

import "time"

// Position 唯一标识上游 Kafka 中的一次投递。
type Position struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	Offset    int64  `json:"offset"`
}

// Backup 指向 Redis 中一笔尚待确认的原始成交。
type Backup struct {
	Owner    string
	Position Position
}

// Record 保存原始成交消息、Kafka 投递位置和链路计时信息。
type Record struct {
	Topic       string
	Partition   int
	Offset      int64
	Value       []byte
	ReceivedAt  time.Time
	IngestedAt  time.Time // 接入端首次取到这次投递的时刻，缺失时为零值。
	BackupOwner string    // Redis 备份所属实例，仅 gRPC 路径填写。
}

func (r Record) Position() Position {
	return Position{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset}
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
