package monitor

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Delivery struct {
	Results       *prometheus.CounterVec
	RetryRejected prometheus.Counter
	Abandoned     *prometheus.CounterVec
	pending       prometheus.Gauge
	publishTime   prometheus.Histogram
}

func NewReceivedCounter(registry *prometheus.Registry) prometheus.Counter {
	return promauto.With(registry).NewCounter(prometheus.CounterOpts{
		Name: "push_received_total",
		Help: "Raw trades fetched by the ingest service.",
	})
}

// NewDelivery 注册分发或发布指标。stage 使用 dispatch 或 publish。
func NewDelivery(registry *prometheus.Registry, stage string, retryDepth func() int, retryCapacity int) *Delivery {
	metrics := promauto.With(registry)
	labels := prometheus.Labels{"stage": stage}
	delivery := &Delivery{
		Results: metrics.NewCounterVec(prometheus.CounterOpts{
			Name: "push_" + stage + "_total",
			Help: "Messages by first write or background retry result.",
		}, []string{"attempt", "result"}),
		RetryRejected: metrics.NewCounter(prometheus.CounterOpts{
			Name: "push_retry_rejected_total", Help: "Messages rejected by a full retry queue.", ConstLabels: labels,
		}),
		Abandoned: metrics.NewCounterVec(prometheus.CounterOpts{
			Name: "push_delivery_abandoned_total", Help: "Messages no longer tracked after an unconfirmed write.", ConstLabels: labels,
		}, []string{"reason"}),
	}
	for _, attempt := range []string{"first", "retry"} {
		for _, result := range []string{"success", "error", "timeout", "canceled"} {
			delivery.Results.WithLabelValues(attempt, result)
		}
	}
	for _, reason := range []string{"retry_full", "retry_failed", "canceled", "shutdown"} {
		delivery.Abandoned.WithLabelValues(reason)
	}
	metrics.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "push_retry_depth", Help: "Batches waiting for background retry.", ConstLabels: labels,
	}, func() float64 { return float64(retryDepth()) })
	metrics.NewGauge(prometheus.GaugeOpts{
		Name: "push_retry_capacity", Help: "Capacity of the background retry queue in batches.", ConstLabels: labels,
	}).Set(float64(retryCapacity))
	if stage == "publish" {
		delivery.pending = metrics.NewGauge(prometheus.GaugeOpts{
			Name: "push_unconfirmed_reminders", Help: "Reminders being written or waiting for background retry.",
		})
		delivery.publishTime = metrics.NewHistogram(prometheus.HistogramOpts{
			Name: "push_publish_seconds", Help: "Time from earliest included trade ingestion to Kafka confirmation.", Buckets: latencyBuckets,
		})
	}
	return delivery
}

func (d *Delivery) Start(count int) {
	if d.pending != nil {
		d.pending.Add(float64(count))
	}
}

func (d *Delivery) Finish(count int) {
	if d.pending != nil {
		d.pending.Sub(float64(count))
	}
}

func (d *Delivery) ObservePublish(ingestedAt, confirmedAt time.Time) {
	if d.publishTime != nil {
		observeLatency(d.publishTime, ingestedAt, confirmedAt)
	}
}
