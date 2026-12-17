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

	"trade-push/kafkautil"
	"trade-push/mock"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
		fmt.Println("用法：trade-mock manual -pieces=3，或 trade-mock auto -tps=100 -count=1000")
		return nil
	}
	mode := args[0]
	flags := flag.NewFlagSet("trade-mock "+mode, flag.ContinueOnError)
	brokerList := flags.String("brokers", os.Getenv("KAFKA_BROKERS"), "Kafka Broker 地址，逗号分隔")
	topic := flags.String("topic", os.Getenv("KAFKA_UPSTREAM_TOPIC"), "上游成交 Topic")
	var pieces, tps int
	var count int64
	var gap time.Duration
	defaultSource := mock.NoKey
	switch mode {
	case "manual":
		flags.IntVar(&pieces, "pieces", 1, "同一委托发送的分笔数")
		flags.DurationVar(&gap, "gap", 0, "分笔之间的发送间隔")
	case "auto":
		flags.IntVar(&tps, "tps", 100, "每秒发送的原始成交笔数")
		flags.Int64Var(&count, "count", 0, "本轮发送总笔数，0 表示持续发送")
		defaultSource = mock.Mixed
	default:
		return fmt.Errorf("未知发送模式 %q，请使用 manual 或 auto", mode)
	}
	strategy := flags.String("source", string(defaultSource), "来源策略：no-key、client-key、entrust-key、mixed")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *topic == "" {
		return errors.New("请通过启动参数或 KAFKA_UPSTREAM_TOPIC 配置上游成交 Topic")
	}
	source, err := mock.ParseSource(*strategy)
	if err != nil {
		return err
	}
	brokers := strings.Split(*brokerList, ",")
	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
		if brokers[i] == "" {
			return errors.New("需要通过 -brokers 或 KAFKA_BROKERS 配置 Kafka Broker")
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	writer := kafkautil.NewSyncWriter(brokers, *topic)
	defer writer.Close()
	if mode == "manual" {
		err = mock.SendManual(ctx, writer, source, pieces, gap)
	} else {
		err = mock.SendAuto(ctx, writer, source, tps, count)
	}
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
