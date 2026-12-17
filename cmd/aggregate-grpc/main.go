package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"trade-push/aggregate"
	"trade-push/direct"
	"trade-push/monitor"
	"trade-push/pending"
	"trade-push/registry"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("trade-aggregate-grpc", flag.ContinueOnError)
	brokers := flags.String("brokers", os.Getenv("KAFKA_BROKERS"), "Kafka Broker 地址，逗号分隔")
	topic := flags.String("output-topic", os.Getenv("KAFKA_REMINDER_TOPIC"), "下游提醒 Topic")
	listen := flags.String("listen", ":50051", "gRPC 监听地址")
	advertise := flags.String("advertise", "", "注册到 etcd 的可达地址，默认使用本实例的 IPv4")
	etcdAddresses := flags.String("etcd", "etcd:2379", "etcd 地址，逗号分隔")
	redisAddress := flags.String("redis", "redis:6379", "Redis 地址")
	namespace := flags.String("namespace", "trade-push-b", "方案 B 共享的 etcd 和 Redis 命名空间")
	receiveQueue := flags.Int("receive-queue", 16, "待交给聚合流水线的 gRPC 批次容量")
	window := flags.Duration("window", 5*time.Second, "聚合窗口长度")
	enabled := flags.Bool("aggregate", true, "开启窗口聚合")
	input := flags.Int("input-capacity", 100, "聚合输入通道的记录容量")
	windowQueue := flags.Int("window-queue", 2, "待发送队列的批次容量")
	metricsAddr := flags.String("metrics-addr", "", "指标监听地址，例如 :2112")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *topic == "" || *redisAddress == "" {
		return errors.New("请通过启动参数配置提醒 Topic 和 Redis 地址")
	}
	addresses := strings.Split(*brokers, ",")
	for i, broker := range addresses {
		addresses[i] = strings.TrimSpace(broker)
		if addresses[i] == "" {
			return errors.New("需要配置 Kafka Broker 地址")
		}
	}
	config := direct.AggregateConfig{
		Listen: *listen, Advertise: *advertise, ReceiveQueue: *receiveQueue, Brokers: addresses, OutputTopic: *topic,
		Pipeline: aggregate.PipelineConfig{
			WindowDuration: *window, AggregateEnabled: *enabled, InputCapacity: *input, WindowQueueCapacity: *windowQueue,
		},
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	directory, err := registry.Connect(strings.Split(*etcdAddresses, ","), *namespace)
	if err != nil {
		return err
	}
	defer directory.Close()
	redisClient := redis.NewClient(&redis.Options{
		Addr: *redisAddress, MaxRetries: -1, ContextTimeoutEnabled: true,
	})
	defer redisClient.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	err = redisClient.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("连接 Redis: %w", err)
	}
	metrics := monitor.NewRegistry()
	stopMetrics, err := monitor.Start(*metricsAddr, metrics)
	if err != nil {
		return err
	}
	defer stopMetrics()
	return direct.RunAggregate(ctx, config, directory, pending.New(redisClient, *namespace), metrics)
}
