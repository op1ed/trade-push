package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/segmentio/kafka-go"

	"trade-push/display"
	"trade-push/monitor"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("trade-display", flag.ContinueOnError)
	brokerList := flags.String("brokers", os.Getenv("KAFKA_BROKERS"), "Kafka Broker 地址，逗号分隔")
	topic := flags.String("input-topic", os.Getenv("KAFKA_REMINDER_TOPIC"), "提醒结果 Topic")
	groupID := flags.String("group-id", "trade-push-display", "展示服务消费组")
	readerQueue := flags.Int("reader-queue", 100, "每个分区 Reader 的预读条数")
	listen := flags.String("listen", ":8080", "查询和指标监听地址")
	mysqlAddr := flags.String("mysql", "mysql:3306", "MySQL 地址")
	mysqlUser := flags.String("mysql-user", "trade_display", "MySQL 用户名")
	mysqlDB := flags.String("mysql-database", "trade_push", "MySQL 数据库名")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *topic == "" || *groupID == "" || *readerQueue <= 0 {
		return errors.New("请通过启动参数配置提醒 Topic、展示消费组和预读容量")
	}
	password := os.Getenv("DISPLAY_MYSQL_PASSWORD")
	if *mysqlAddr == "" || *mysqlUser == "" || *mysqlDB == "" || password == "" {
		return errors.New("需要 MySQL 地址、用户名、数据库名及 DISPLAY_MYSQL_PASSWORD")
	}
	brokers := strings.Split(*brokerList, ",")
	for i, broker := range brokers {
		brokers[i] = strings.TrimSpace(broker)
		if brokers[i] == "" {
			return errors.New("需要配置 Kafka Broker 地址")
		}
	}
	group := kafka.ConsumerGroupConfig{
		ID: *groupID, Brokers: brokers, Topics: []string{*topic}, StartOffset: kafka.FirstOffset,
	}

	config := mysql.NewConfig()
	config.Net, config.Addr = "tcp", *mysqlAddr
	config.User, config.Passwd, config.DBName = *mysqlUser, password, *mysqlDB
	config.ParseTime = true
	config.Timeout = 5 * time.Second
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return fmt.Errorf("配置 MySQL 连接: %w", err)
	}
	db := sql.OpenDB(connector)
	defer db.Close()
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(3 * time.Minute)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	store := display.NewStore(db)
	initCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = store.Init(initCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("初始化提醒表: %w", err)
	}
	return serve(ctx, *listen, group, *readerQueue, store)
}

func serve(ctx context.Context, address string, group kafka.ConsumerGroupConfig, queueCapacity int, store *display.Store) error {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("监听展示查询地址: %w", err)
	}
	defer listener.Close()
	metrics := monitor.NewRegistry()
	stats := monitor.NewDisplay(metrics)
	server := &http.Server{
		Handler: display.NewHandler(store, metrics), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second,
	}
	runCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			stop(fmt.Errorf("展示查询服务: %w", err))
		}
	}()
	log.Printf("展示查询已监听 %s，消费 Topic=%s", listener.Addr(), group.Topics[0])
	if err := display.Consume(runCtx, group, queueCapacity, store, stats); err != nil {
		stop(err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		server.Close()
	}
	cause := context.Cause(runCtx)
	if ctx.Err() != nil && errors.Is(cause, ctx.Err()) {
		return nil
	}
	return cause
}
