package kafkautil

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"

	"trade-push/monitor"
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
	first            *kafka.Writer
	retry            *kafka.Writer
	queue            chan retryBatch
	stop             context.CancelFunc
	done             chan struct{}
	stats            *monitor.Delivery
	trackPublishTime bool
	onConfirmed      func(context.Context, []kafka.Message) error
}

func NewRetryWriter(ctx context.Context, brokers []string, topic string, registry *prometheus.Registry, stage string, onConfirmed func(context.Context, []kafka.Message) error) *RetryWriter {
	first := NewSyncWriter(brokers, topic)
	first.MaxAttempts = 1

	retryCtx, stop := context.WithCancel(ctx)
	queue := make(chan retryBatch, retryQueueCapacity)
	writer := &RetryWriter{
		first:            first,
		retry:            NewSyncWriter(brokers, topic),
		queue:            queue,
		stop:             stop,
		done:             make(chan struct{}),
		stats:            monitor.NewDelivery(registry, stage, func() int { return len(queue) }, cap(queue)),
		trackPublishTime: stage == "publish",
		onConfirmed:      onConfirmed,
	}
	go writer.runRetries(retryCtx)
	return writer
}

// SendBatch 返回 nil 表示首发已完成，失败项已入队或按队列满的规则记录。
// records 只用于定位失败批次。调用后 messages 中的字节切片应保持只读。
func (w *RetryWriter) SendBatch(ctx context.Context, records []protocol.Record, messages ...kafka.Message) error {
	w.stats.Start(len(messages))
	err := w.first.WriteMessages(ctx, messages...)
	failed, cause := w.recordResults(ctx, "first", messages, err)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		w.abandon("canceled", len(failed))
		return ctx.Err()
	}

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
		w.abandon("canceled", len(failed))
		return ctx.Err()
	case w.queue <- retryBatch{messages: failed, source: source}:
		log.Printf("Kafka 首发失败，已排队重试 topic=%s 来源=%s 条数=%d 错误=%v",
			w.first.Topic, source, len(failed), cause)
	default:
		w.stats.RetryRejected.Add(float64(len(failed)))
		w.abandon("retry_full", len(failed))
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
		case batch, ok := <-w.queue:
			if !ok {
				return
			}
			err := w.retry.WriteMessages(ctx, batch.messages...)
			failed, cause := w.recordResults(ctx, "retry", batch.messages, err)
			if len(failed) > 0 {
				reason := "retry_failed"
				if ctx.Err() != nil {
					reason = "shutdown"
				}
				w.abandon(reason, len(failed))
				log.Printf("Kafka 后台重试仍失败 topic=%s 来源=%s 条数=%d 错误=%v",
					w.retry.Topic, batch.source, len(failed), cause)
			}
		}
	}
}

// Drain 等待后台重试。调用前需先结束所有 SendBatch 调用。
func (w *RetryWriter) Drain(ctx context.Context) {
	close(w.queue)
	select {
	case <-w.done:
	case <-ctx.Done():
		w.stop()
	}
}

// Close 在各分区停止发送后关闭 Writer。
func (w *RetryWriter) Close() {
	w.stop()
	<-w.done
	if pending := len(w.queue); pending > 0 {
		log.Printf("Kafka 发送服务退出，仍有 %d 批待重试 topic=%s", pending, w.retry.Topic)
		for range pending {
			batch := <-w.queue
			w.abandon("shutdown", len(batch.messages))
		}
	}
	w.first.Close()
	w.retry.Close()
}

func (w *RetryWriter) recordResults(ctx context.Context, attempt string, messages []kafka.Message, err error) ([]kafka.Message, error) {
	confirmedAt := time.Now()
	if err == nil {
		for _, message := range messages {
			w.observeConfirmation(message, confirmedAt)
		}
		w.confirm(attempt, len(messages))
		w.afterConfirmation(ctx, messages)
		return nil, nil
	}

	var outcomes kafka.WriteErrors
	if !errors.As(err, &outcomes) || len(outcomes) != len(messages) {
		// 整批错误没有逐条结果，整批交给重试。
		w.stats.Results.WithLabelValues(attempt, writeResult(err)).Add(float64(len(messages)))
		return messages, err
	}

	var failed, confirmed []kafka.Message
	var firstErr error
	for index, outcome := range outcomes {
		if outcome == nil {
			w.observeConfirmation(messages[index], confirmedAt)
			if w.onConfirmed != nil {
				confirmed = append(confirmed, messages[index])
			}
			continue
		}
		w.stats.Results.WithLabelValues(attempt, writeResult(outcome)).Inc()
		failed = append(failed, messages[index])
		if firstErr == nil {
			firstErr = outcome
		}
	}
	w.confirm(attempt, len(messages)-len(failed))
	w.afterConfirmation(ctx, confirmed)
	return failed, firstErr
}

func (w *RetryWriter) afterConfirmation(ctx context.Context, messages []kafka.Message) {
	if len(messages) > 0 && w.onConfirmed != nil && ctx.Err() == nil {
		if err := w.onConfirmed(ctx, messages); err != nil {
			log.Printf("Kafka 已确认，成交备份清理失败 topic=%s 提醒数=%d 错误=%v", w.first.Topic, len(messages), err)
		}
	}
}

func (w *RetryWriter) observeConfirmation(message kafka.Message, confirmedAt time.Time) {
	if w.trackPublishTime {
		w.stats.ObservePublish(readIngestTime(message.Headers), confirmedAt)
	}
}

func (w *RetryWriter) confirm(attempt string, count int) {
	w.stats.Results.WithLabelValues(attempt, "success").Add(float64(count))
	w.stats.Finish(count)
}

func (w *RetryWriter) abandon(reason string, count int) {
	w.stats.Abandoned.WithLabelValues(reason).Add(float64(count))
	w.stats.Finish(count)
}

func writeResult(err error) string {
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kafka.RequestTimedOut) ||
		(errors.As(err, &netErr) && netErr.Timeout()) {
		return "timeout"
	}
	return "error"
}
