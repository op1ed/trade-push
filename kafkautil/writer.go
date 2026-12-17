package kafkautil

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"

	"trade-push/protocol"
)

const retryQueueCapacity = 64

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

type retryBatch struct {
	messages []kafka.Message
	source   string
}

// RetryWriter 把首发和后台重试分开，每个实例共用一个有界重试队列。
type RetryWriter struct {
	first *kafka.Writer
	retry *kafka.Writer
	queue chan retryBatch
	stop  context.CancelFunc
	done  chan struct{}
}

func NewRetryWriter(ctx context.Context, brokers []string, topic string) *RetryWriter {
	first := NewSyncWriter(brokers, topic)
	first.MaxAttempts = 1

	retryCtx, stop := context.WithCancel(ctx)
	writer := &RetryWriter{
		first: first,
		retry: NewSyncWriter(brokers, topic),
		queue: make(chan retryBatch, retryQueueCapacity),
		stop:  stop,
		done:  make(chan struct{}),
	}
	go writer.runRetries(retryCtx)
	return writer
}

// SendBatch 返回 nil 表示首发已完成，失败项已入队或按队列满的规则记录。
// records 只用于定位失败批次。调用后 messages 中的字节切片应保持只读。
func (w *RetryWriter) SendBatch(ctx context.Context, records []protocol.Record, messages ...kafka.Message) error {
	err := w.first.WriteMessages(ctx, messages...)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	failed, cause := failedMessages(messages, err)
	if len(failed) == 0 {
		return nil
	}
	source := "未知来源"
	if len(records) > 0 {
		first, last := records[0], records[len(records)-1]
		source = fmt.Sprintf("%s/%d Offset %d–%d", first.Topic, first.Partition, first.Offset, last.Offset)
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case w.queue <- retryBatch{messages: failed, source: source}:
		log.Printf("Kafka 首发失败，已排队重试 topic=%s 来源=%s 条数=%d 错误=%v",
			w.first.Topic, source, len(failed), cause)
	default:
		log.Printf("Kafka 重试队列已满，丢弃失败项 topic=%s 来源=%s 条数=%d 错误=%v",
			w.first.Topic, source, len(failed), cause)
	}
	return nil
}

func (w *RetryWriter) runRetries(ctx context.Context) {
	defer close(w.done)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case batch := <-w.queue:
			if err := w.retry.WriteMessages(ctx, batch.messages...); err != nil {
				failed, cause := failedMessages(batch.messages, err)
				log.Printf("Kafka 后台重试仍失败 topic=%s 来源=%s 条数=%d 错误=%v",
					w.retry.Topic, batch.source, len(failed), cause)
			}
		}
	}
}

// Close 在各分区停止发送后关闭 Writer。
func (w *RetryWriter) Close() {
	w.stop()
	<-w.done
	if pending := len(w.queue); pending > 0 {
		log.Printf("Kafka 发送服务退出，仍有 %d 批待重试 topic=%s", pending, w.retry.Topic)
	}
	w.first.Close()
	w.retry.Close()
}

func failedMessages(messages []kafka.Message, err error) ([]kafka.Message, error) {
	var outcomes kafka.WriteErrors
	if !errors.As(err, &outcomes) || len(outcomes) != len(messages) {
		// 整批错误没有逐条结果，整批交给重试。
		return messages, err
	}

	var failed []kafka.Message
	var firstErr error
	for index, outcome := range outcomes {
		if outcome != nil {
			failed = append(failed, messages[index])
			if firstErr == nil {
				firstErr = outcome
			}
		}
	}
	return failed, firstErr
}
