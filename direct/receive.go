package direct

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"trade-push/pending"
	"trade-push/protocol"
)

// inbox 是 gRPC 接收与故障恢复共用的有界输入。
type inbox struct {
	ctx     context.Context
	stop    context.CancelCauseFunc
	owner   string
	store   *pending.Store
	batches chan []protocol.Record
	slots   chan struct{}
}

func newInbox(ctx context.Context, stop context.CancelCauseFunc, owner string, store *pending.Store, capacity int) *inbox {
	return &inbox{
		ctx: ctx, stop: stop, owner: owner, store: store,
		batches: make(chan []protocol.Record, capacity), slots: make(chan struct{}, capacity),
	}
}

func (in *inbox) Push(ctx context.Context, request *PushRequest) (*PushResponse, error) {
	if request.Instance != in.owner || in.ctx.Err() != nil {
		return nil, status.Error(codes.Unavailable, "目标聚合实例已变更")
	}
	if len(request.Records) == 0 || len(request.Records) > maxBatchRecords {
		return nil, status.Error(codes.InvalidArgument, "成交批次大小无效")
	}
	response := &PushResponse{Accepted: make([]protocol.Position, 0, len(request.Records))}
	for _, delivery := range request.Records {
		source := delivery.Position
		if source.Topic == "" || len(source.Topic) > 249 || strings.Contains(source.Topic, ":") ||
			source.Partition < 0 || source.Offset < 0 || len(delivery.Value) == 0 {
			return nil, status.Error(codes.InvalidArgument, "成交来源或原文无效")
		}
		response.Accepted = append(response.Accepted, source)
	}

	// 先预留内存批次位置，再写 Redis。写成功后交给接收协程，无需等封窗。
	select {
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case <-in.ctx.Done():
		return nil, status.Error(codes.Unavailable, "聚合实例正在退出")
	case in.slots <- struct{}{}:
	default:
		return nil, status.Error(codes.ResourceExhausted, "聚合输入队列已满")
	}
	// Redis 操作由实例生命周期管理。客户端超时后，已写入的成交仍会入窗。
	records, err := in.store.Save(in.ctx, in.owner, request.Records)
	if err != nil {
		<-in.slots
		// 部分写入或丢失响应时无法确定哪些记录已落库，交给租约接管统一恢复。
		in.stop(fmt.Errorf("实例 %s 接收备份未确认: %w", in.owner, err))
		return nil, status.Error(codes.Unavailable, "接收备份未确认")
	}
	if in.ctx.Err() != nil {
		<-in.slots
		return nil, status.Error(codes.Unavailable, "聚合实例已停止处理")
	}
	if len(records) == 0 {
		<-in.slots
	} else {
		in.batches <- records
	}
	return response, nil
}

func (in *inbox) recover(ctx context.Context, records []protocol.Record) error {
	if len(records) == 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case in.slots <- struct{}{}:
		in.batches <- records
		return nil
	}
}

func (in *inbox) read(ctx context.Context, output chan<- protocol.Record) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case batch, ok := <-in.batches:
			if !ok {
				return nil
			}
			for _, record := range batch {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case output <- record:
				}
			}
			<-in.slots
		}
	}
}
