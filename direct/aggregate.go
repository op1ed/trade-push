package direct

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc"

	"trade-push/aggregate"
	"trade-push/kafkautil"
	"trade-push/monitor"
	"trade-push/pending"
	"trade-push/protocol"
	"trade-push/registry"
)

type AggregateConfig struct {
	Listen       string
	Advertise    string
	ReceiveQueue int
	Brokers      []string
	OutputTopic  string
	Pipeline     aggregate.PipelineConfig
}

// RunAggregate 让一个 gRPC 实例负责一条共用聚合流水线。
func RunAggregate(ctx context.Context, config AggregateConfig, directory *registry.Registry, store *pending.Store, metrics *prometheus.Registry) error {
	if config.ReceiveQueue <= 0 {
		return errors.New("gRPC 接收批次容量必须大于 0")
	}
	listener, err := net.Listen("tcp", config.Listen)
	if err != nil {
		return fmt.Errorf("监听 gRPC: %w", err)
	}
	defer listener.Close()
	address, err := advertiseAddress(config.Advertise, listener.Addr().(*net.TCPAddr))
	if err != nil {
		return err
	}
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return fmt.Errorf("生成实例 ID: %w", err)
	}
	owner := hex.EncodeToString(token[:])

	// 进程收到退出信号后留时间排空存量，实例失去租约时立即停下来。
	runCtx, stop := context.WithCancelCause(context.WithoutCancel(ctx))
	defer stop(nil)
	member, err := directory.Register(runCtx, owner, address)
	if err != nil {
		return err
	}
	defer member.Close()
	go func() {
		select {
		case <-member.Done():
			stop(fmt.Errorf("聚合实例租约已失效 id=%s", owner))
		case <-runCtx.Done():
		}
	}()
	log.Printf("gRPC 聚合实例已注册 id=%s 地址=%s", owner, address)

	input := newInbox(runCtx, stop, owner, store, config.ReceiveQueue)
	confirmed := func(ctx context.Context, messages []kafka.Message) error {
		var backups []protocol.Backup
		for _, message := range messages {
			backups = append(backups, message.WriterData.([]protocol.Backup)...)
		}
		return store.Delete(ctx, backups)
	}
	writer := kafkautil.NewRetryWriter(runCtx, config.Brokers, config.OutputTopic, metrics, "publish", confirmed)
	defer writer.Close()
	aggregateMetrics := monitor.NewAggregate(metrics)
	pipeDone := make(chan struct{})
	go func() {
		defer close(pipeDone)
		publish := func(ctx context.Context, records []protocol.Record, reminders map[aggregate.EntrustKey]aggregate.Reminder) error {
			return aggregate.WriteReminders(ctx, writer, records, reminders)
		}
		if err := aggregate.RunPipeline(runCtx, config.Pipeline, input.read, publish, aggregateMetrics); err != nil {
			stop(err)
		}
	}()

	recoveryCtx, stopRecovery := context.WithCancel(runCtx)
	recoveryDone := make(chan struct{})
	replay := recovery{
		member: member, store: store, inbox: input, claims: make(map[string]*recoveryProgress),
		recovered: promauto.With(metrics).NewCounter(prometheus.CounterOpts{
			Name: "push_recovered_total", Help: "Pending trades read into a new aggregation instance during takeover.",
		}),
	}
	go func() {
		defer close(recoveryDone)
		replay.run(recoveryCtx, directory)
	}()
	server := newServer(input)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			stop(fmt.Errorf("gRPC 接收服务: %w", err))
		}
	}()

	select {
	case <-ctx.Done():
	case <-runCtx.Done():
	}
	stopRecovery()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if runCtx.Err() == nil {
		if err := member.Drain(shutdownCtx); err != nil {
			stop(fmt.Errorf("摘除实例路由: %w", err))
		}
	}
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		server.GracefulStop()
	}()
	select {
	case <-serverDone:
	case <-runCtx.Done():
		server.Stop()
	case <-shutdownCtx.Done():
		stop(shutdownCtx.Err())
		server.Stop()
	}
	<-serverDone
	<-recoveryDone
	close(input.batches)
	select {
	case <-pipeDone:
	case <-shutdownCtx.Done():
		stop(shutdownCtx.Err())
		<-pipeDone
	}
	if runCtx.Err() == nil {
		writer.Drain(shutdownCtx)
	}
	return context.Cause(runCtx)
}

func advertiseAddress(explicit string, listen *net.TCPAddr) (string, error) {
	if explicit != "" {
		host, port, err := net.SplitHostPort(explicit)
		if err != nil || host == "" || port == "" || port == "0" {
			return "", fmt.Errorf("聚合注册地址应为主机:端口，收到 %q", explicit)
		}
		return explicit, nil
	}
	if listen.IP != nil && !listen.IP.IsUnspecified() {
		return listen.String(), nil
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "", err
	}
	for _, addr := range addrs {
		if network, ok := addr.(*net.IPNet); ok && network.IP.To4() != nil && !network.IP.IsLoopback() {
			return net.JoinHostPort(network.IP.String(), strconv.Itoa(listen.Port)), nil
		}
	}
	return "", errors.New("未找到可注册的 IPv4 地址，请配置 -advertise")
}
