package direct

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"trade-push/protocol"
)

const (
	pushMethod      = "/trade.Trades/Push"
	maxRequestBytes = 4 << 20
	maxBatchRecords = 500
)

type PushRequest struct {
	Instance string              `json:"instance"`
	Records  []protocol.Delivery `json:"records"`
}

type PushResponse struct {
	Accepted []protocol.Position `json:"accepted"`
}

type pushService interface {
	Push(context.Context, *PushRequest) (*PushResponse, error)
}

type jsonCodec struct{}

func (jsonCodec) Name() string                           { return "json" }
func (jsonCodec) Marshal(value any) ([]byte, error)      { return json.Marshal(value) }
func (jsonCodec) Unmarshal(data []byte, value any) error { return json.Unmarshal(data, value) }

func newServer(receiver pushService) *grpc.Server {
	server := grpc.NewServer(grpc.ForceServerCodec(jsonCodec{}), grpc.MaxRecvMsgSize(maxRequestBytes), grpc.WaitForHandlers(true))
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "trade.Trades",
		HandlerType: (*pushService)(nil),
		Methods:     []grpc.MethodDesc{{MethodName: "Push", Handler: handlePush}},
	}, receiver)
	return server
}

func handlePush(service any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
	request := new(PushRequest)
	if err := decode(request); err != nil {
		return nil, err
	}
	receiver := service.(pushService)
	if intercept == nil {
		return receiver.Push(ctx, request)
	}
	return intercept(ctx, request, &grpc.UnaryServerInfo{Server: service, FullMethod: pushMethod},
		func(ctx context.Context, req any) (any, error) {
			return receiver.Push(ctx, req.(*PushRequest))
		})
}

func connect(address string) (*grpc.ClientConn, error) {
	return grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(jsonCodec{}), grpc.MaxCallSendMsgSize(maxRequestBytes)))
}

func push(ctx context.Context, conn *grpc.ClientConn, request *PushRequest) (*PushResponse, error) {
	response := new(PushResponse)
	if err := conn.Invoke(ctx, pushMethod, request, response); err != nil {
		return nil, err
	}
	return response, nil
}
