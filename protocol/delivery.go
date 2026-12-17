package protocol

import "time"

// Delivery 是 gRPC 分发和 Redis 备份共用的原始成交载体。
type Delivery struct {
	Position   Position  `json:"source"`
	Value      []byte    `json:"value"`
	IngestedAt time.Time `json:"ingested_at"`
}

func (d Delivery) Record(owner string) Record {
	record := NewRecord(d.Position.Topic, d.Position.Partition, d.Position.Offset, d.Value)
	record.IngestedAt = d.IngestedAt
	record.BackupOwner = owner
	return record
}
