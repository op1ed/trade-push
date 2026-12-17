package kafkautil

import (
	"time"

	"github.com/segmentio/kafka-go"
)

// NewSyncWriter 按 Key 进行哈希分区，并同步等待写入确认。
func NewSyncWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafka.Hash{},
		BatchTimeout: 10 * time.Millisecond,
		MaxAttempts:  3,
		RequiredAcks: kafka.RequireAll,
		Async:        false,
	}
}
