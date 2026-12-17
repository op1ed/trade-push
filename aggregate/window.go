package aggregate

import (
	"errors"
	"time"

	"trade-push/protocol"
)

type window struct {
	deadline time.Time
	records  []protocol.Record
}

// Receiver 管理一个聚合单元的当前窗口，由接收协程串行调用。
// 内部 Kafka 方案每个分区使用一个，gRPC 方案每个聚合实例使用一个。
type Receiver struct {
	duration         time.Duration
	aggregateEnabled bool
	current          *window
}

// NewReceiver 创建一个空闲的接收器。窗口长度仅在开启聚合时使用。
func NewReceiver(duration time.Duration, aggregateEnabled bool) (*Receiver, error) {
	if aggregateEnabled && duration <= 0 {
		return nil, errors.New("聚合窗口长度必须大于 0")
	}
	return &Receiver{duration: duration, aggregateEnabled: aggregateEnabled}, nil
}

// Add 在关闭聚合时立即返回单条记录。
// 开启聚合时按接收时刻归窗，只有旧窗到期时才交出旧窗记录。
func (r *Receiver) Add(record protocol.Record) []protocol.Record {
	if !r.aggregateEnabled {
		return []protocol.Record{record}
	}

	now := time.Now()
	sealed := r.CloseIfDue(now)
	if r.current == nil {
		r.current = &window{deadline: now.Add(r.duration)}
	}
	r.current.records = append(r.current.records, record)
	return sealed
}

// Deadline 返回当前窗口的截止时刻，空闲时 ok 为 false。
func (r *Receiver) Deadline() (deadline time.Time, ok bool) {
	if r.current == nil {
		return time.Time{}, false
	}
	return r.current.deadline, true
}

// CloseIfDue 交出到期窗口的记录，供接收协程在定时器触发时调用。
func (r *Receiver) CloseIfDue(now time.Time) []protocol.Record {
	if r.current == nil || now.Before(r.current.deadline) {
		return nil
	}

	records := r.current.records
	r.current = nil
	return records
}
