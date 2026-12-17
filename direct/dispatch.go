package direct

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"trade-push/monitor"
	"trade-push/protocol"
)

const (
	retryCapacity = 64
	retryAttempts = 3
	retryDelay    = 200 * time.Millisecond
)

type routedDeal struct {
	delivery protocol.Delivery
	key      []byte
}

type retryBatch struct {
	deals  []routedDeal
	source string
}

// Dispatcher 将接入批次按目标实例拆分，同一源分区仍按批次推进进度。
type Dispatcher struct {
	router  *Router
	timeout time.Duration
	slots   chan struct{}
	retries chan retryBatch
	stats   *monitor.Delivery
	stop    context.CancelFunc
	done    chan struct{}
}

func NewDispatcher(ctx context.Context, router *Router, timeout time.Duration, concurrency int, registry *prometheus.Registry) *Dispatcher {
	ctx, stop := context.WithCancel(ctx)
	retries := make(chan retryBatch, retryCapacity)
	d := &Dispatcher{
		router: router, timeout: timeout, slots: make(chan struct{}, concurrency), retries: retries,
		stats: monitor.NewDelivery(registry, "dispatch", func() int { return len(retries) }, cap(retries)),
		stop:  stop, done: make(chan struct{}),
	}
	go d.runRetries(ctx)
	return d
}

func (d *Dispatcher) Handoff(ctx context.Context, records []protocol.Record) error {
	if len(records) == 0 {
		return nil
	}
	deals := make([]routedDeal, 0, len(records))
	for _, record := range records {
		key, err := protocol.DealRouteKey(record.Value)
		if err != nil {
			return fmt.Errorf("提取路由键（%s/%d/%d）: %w", record.Topic, record.Partition, record.Offset, err)
		}
		deals = append(deals, routedDeal{
			key: key,
			delivery: protocol.Delivery{
				Position: record.Position(), Value: record.Value, IngestedAt: record.ReceivedAt,
			},
		})
	}
	// 没有在线实例时，本批留在接入端，Kafka Offset 停在已完成的位置。
	ring, err := d.router.waitForTarget(ctx)
	if err != nil {
		return err
	}
	failed, cause := d.send(ctx, "first", ring, deals)
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(failed) == 0 {
		return nil
	}
	first, last := records[0], records[len(records)-1]
	source := fmt.Sprintf("%s/%d Offset %d–%d", first.Topic, first.Partition, first.Offset, last.Offset)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case d.retries <- retryBatch{deals: failed, source: source}:
		log.Printf("gRPC 首发失败，已排队重试 来源=%s 条数=%d 错误=%v", source, len(failed), cause)
	default:
		d.stats.RetryRejected.Add(float64(len(failed)))
		d.stats.Abandoned.WithLabelValues("retry_full").Add(float64(len(failed)))
		log.Printf("gRPC 重试队列已满 来源=%s 条数=%d 错误=%v", source, len(failed), cause)
	}
	return nil
}

func (d *Dispatcher) runRetries(ctx context.Context) {
	defer close(d.done)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case batch := <-d.retries:
			var cause error
			for attempt := 0; attempt < retryAttempts && len(batch.deals) > 0; attempt++ {
				select {
				case <-ctx.Done():
					d.stats.Abandoned.WithLabelValues("shutdown").Add(float64(len(batch.deals)))
					log.Printf("gRPC 重试中止 来源=%s 条数=%d", batch.source, len(batch.deals))
					return
				case <-time.After(retryDelay):
				}
				ring, _ := d.router.snapshot()
				batch.deals, cause = d.send(ctx, "retry", ring, batch.deals)
			}
			if len(batch.deals) > 0 {
				reason := "retry_failed"
				if ctx.Err() != nil {
					reason = "shutdown"
				}
				d.stats.Abandoned.WithLabelValues(reason).Add(float64(len(batch.deals)))
				log.Printf("gRPC 重试仍未确认 来源=%s 条数=%d 错误=%v", batch.source, len(batch.deals), cause)
			}
		}
	}
}

func (d *Dispatcher) Close() {
	d.stop()
	<-d.done
	if remaining := len(d.retries); remaining > 0 {
		log.Printf("gRPC 接入服务退出，仍有 %d 批待重试", remaining)
		for range remaining {
			batch := <-d.retries
			d.stats.Abandoned.WithLabelValues("shutdown").Add(float64(len(batch.deals)))
		}
	}
}

func (d *Dispatcher) send(ctx context.Context, attempt string, ring hashRing, deals []routedDeal) ([]routedDeal, error) {
	if len(ring) == 0 {
		d.stats.Results.WithLabelValues(attempt, "error").Add(float64(len(deals)))
		return deals, errors.New("没有在线聚合实例")
	}
	byTarget := make(map[*target][]routedDeal)
	for _, deal := range deals {
		destination := ring.lookup(deal.key)
		byTarget[destination] = append(byTarget[destination], deal)
	}
	var workers sync.WaitGroup
	var mu sync.Mutex
	var failed []routedDeal
	var cause error
	for destination, batch := range byTarget {
		workers.Go(func() {
			pending, err := d.sendToTarget(ctx, attempt, destination, batch)
			mu.Lock()
			defer mu.Unlock()
			failed = append(failed, pending...)
			if cause == nil {
				cause = err
			}
		})
	}
	workers.Wait()
	return failed, cause
}

func (d *Dispatcher) sendToTarget(ctx context.Context, attempt string, destination *target, deals []routedDeal) ([]routedDeal, error) {
	var failed []routedDeal
	var cause error
	for len(deals) > 0 {
		// []byte 在 JSON 中以 base64 传输。留出来源字段和请求外壳的空间。
		size, count := 256, 0
		for count < len(deals) && count < maxBatchRecords {
			delivery := deals[count].delivery
			size += base64.StdEncoding.EncodedLen(len(delivery.Value)) + len(delivery.Position.Topic) + 256
			if size > maxRequestBytes {
				break
			}
			count++
		}
		if count == 0 {
			failed = append(failed, deals[0])
			deals = deals[1:]
			d.stats.Results.WithLabelValues(attempt, "error").Inc()
			cause = errors.New("单笔成交超过 gRPC 请求大小限制")
			continue
		}
		pending, err := d.call(ctx, attempt, destination, deals[:count])
		failed = append(failed, pending...)
		if err != nil {
			cause = err
		}
		deals = deals[count:]
	}
	return failed, cause
}

func (d *Dispatcher) call(ctx context.Context, attempt string, destination *target, deals []routedDeal) ([]routedDeal, error) {
	select {
	case <-ctx.Done():
		d.stats.Results.WithLabelValues(attempt, "canceled").Add(float64(len(deals)))
		return deals, ctx.Err()
	case d.slots <- struct{}{}:
	}
	defer func() { <-d.slots }()
	callCtx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	request := &PushRequest{Instance: destination.id, Records: make([]protocol.Delivery, 0, len(deals))}
	for _, deal := range deals {
		request.Records = append(request.Records, deal.delivery)
	}
	response, err := push(callCtx, destination.conn, request)
	if err != nil {
		result := "error"
		switch status.Code(err) {
		case codes.Canceled:
			result = "canceled"
		case codes.DeadlineExceeded:
			result = "timeout"
		}
		d.stats.Results.WithLabelValues(attempt, result).Add(float64(len(deals)))
		return deals, err
	}

	accepted := make(map[protocol.Position]struct{}, len(response.Accepted))
	for _, position := range response.Accepted {
		accepted[position] = struct{}{}
	}
	var failed []routedDeal
	for _, deal := range deals {
		if _, ok := accepted[deal.delivery.Position]; !ok {
			failed = append(failed, deal)
		}
	}
	d.stats.Results.WithLabelValues(attempt, "success").Add(float64(len(deals) - len(failed)))
	if len(failed) > 0 {
		d.stats.Results.WithLabelValues(attempt, "error").Add(float64(len(failed)))
		return failed, errors.New("聚合端回执缺少来源位置")
	}
	return nil, nil
}
