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

	"github.com/segmentio/kafka-go"

	"trade-push/monitor"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("trade-ingest", flag.ContinueOnError)
	transport := flags.String("transport", "kafka", "传输方案（当前支持 kafka）")
	brokerList := flags.String("brokers", os.Getenv("KAFKA_BROKERS"), "Kafka Broker 地址，逗号分隔")
	inputTopic := flags.String("input-topic", os.Getenv("KAFKA_UPSTREAM_TOPIC"), "上游成交 Topic")
	outputTopic := flags.String("output-topic", os.Getenv("KAFKA_INTERNAL_TOPIC"), "内部成交 Topic")
	groupID := flags.String("group-id", os.Getenv("KAFKA_INGEST_GROUP_ID"), "上游接入消费组")
	batchWait := flags.Duration("batch-wait", 500*time.Millisecond, "每批从首条消息开始的最长等待时间")
	batchSize := flags.Int("batch-size", 200, "每批最多交接的记录条数")
	readerQueue := flags.Int("reader-queue", 100, "每个分区 Reader 的预读条数")
	metricsAddr := flags.String("metrics-addr", "", "指标监听地址，例如 :2112")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("请通过启动参数传入配置")
	}
	if *transport != "kafka" {
		return fmt.Errorf("当前支持 -transport=kafka，收到 %q", *transport)
	}
	if *inputTopic == "" || *outputTopic == "" || *groupID == "" {
		return errors.New("需要配置上游成交 Topic、内部成交 Topic 和接入消费组")
	}
	if *inputTopic == *outputTopic {
		return errors.New("上游成交 Topic 和内部成交 Topic 必须不同")
	}

	brokers := strings.Split(*brokerList, ",")
	for index, broker := range brokers {
		brokers[index] = strings.TrimSpace(broker)
		if brokers[index] == "" {
			return errors.New("需要配置 Kafka Broker 地址")
		}
	}

	group := kafka.ConsumerGroupConfig{
		ID:          *groupID,
		Brokers:     brokers,
		Topics:      []string{*inputTopic},
		StartOffset: kafka.FirstOffset,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	registry := monitor.NewRegistry()
	stopMetrics, err := monitor.Start(*metricsAddr, registry)
	if err != nil {
		return err
	}
	defer stopMetrics()
	err = runKafkaIngest(ctx, group, *batchWait, *batchSize, *readerQueue, *outputTopic, registry)
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
