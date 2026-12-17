package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"

	"trade-push/direct"
	"trade-push/ingest"
	"trade-push/monitor"
	"trade-push/registry"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("trade-ingest-grpc", flag.ContinueOnError)
	brokers := flags.String("brokers", os.Getenv("KAFKA_BROKERS"), "Kafka Broker 地址，逗号分隔")
	topic := flags.String("input-topic", os.Getenv("KAFKA_UPSTREAM_TOPIC"), "上游成交 Topic")
	groupID := flags.String("group-id", "trade-push-ingest-b", "方案 B 的上游消费组")
	batchWait := flags.Duration("batch-wait", 500*time.Millisecond, "每批从首条开始的最长等待时间")
	batchSize := flags.Int("batch-size", 200, "每批最多交接的记录条数")
	readerQueue := flags.Int("reader-queue", 100, "每个分区 Reader 的预读条数")
	etcdAddresses := flags.String("etcd", "etcd:2379", "etcd 地址，逗号分隔")
	namespace := flags.String("namespace", "trade-push-b", "方案 B 共享的 etcd 和 Redis 命名空间")
	rpcTimeout := flags.Duration("rpc-timeout", 4*time.Second, "单个 gRPC 批量请求的超时时间")
	rpcConcurrency := flags.Int("rpc-concurrency", 8, "本实例并行调用 gRPC 的上限")
	metricsAddr := flags.String("metrics-addr", "", "指标监听地址，例如 :2112")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *topic == "" || *groupID == "" {
		return errors.New("请通过启动参数配置上游成交 Topic 和方案 B 消费组")
	}
	if *rpcTimeout <= 0 || *rpcConcurrency <= 0 {
		return errors.New("gRPC 超时时间和并发上限必须大于 0")
	}
	addresses := strings.Split(*brokers, ",")
	for i, broker := range addresses {
		addresses[i] = strings.TrimSpace(broker)
		if addresses[i] == "" {
			return errors.New("需要配置 Kafka Broker 地址")
		}
	}
	group := kafka.ConsumerGroupConfig{
		ID: *groupID, Brokers: addresses, Topics: []string{*topic}, StartOffset: kafka.FirstOffset,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	directory, err := registry.Connect(strings.Split(*etcdAddresses, ","), *namespace)
	if err != nil {
		return err
	}
	defer directory.Close()
	metrics := monitor.NewRegistry()
	stopMetrics, err := monitor.Start(*metricsAddr, metrics)
	if err != nil {
		return err
	}
	defer stopMetrics()
	router := direct.NewRouter()
	watchCtx, stopWatch := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		directory.Watch(watchCtx, router.Update)
	}()
	defer func() {
		stopWatch()
		<-watchDone
		router.Close()
	}()
	dispatcher := direct.NewDispatcher(ctx, router, *rpcTimeout, *rpcConcurrency, metrics)
	defer dispatcher.Close()
	err = ingest.Run(ctx, group, *batchWait, *batchSize, *readerQueue, monitor.NewReceivedCounter(metrics), dispatcher.Handoff)
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
