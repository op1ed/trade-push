package monitor

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"trade-push/protocol"
)

var latencyBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 3, 5, 6, 8, 10, 15, 30, 60, 120}

type Aggregate struct {
	ActiveWindows           prometheus.Gauge
	SealedWindows           prometheus.Counter
	EffectiveDeals          prometheus.Counter
	Duplicates              prometheus.Counter
	Generated               *prometheus.CounterVec
	GenerationFailedBatches prometheus.Counter
	generateTime            prometheus.Histogram
	queuesMu                sync.Mutex
	queues                  map[<-chan []protocol.Record]struct{}
}

func NewAggregate(registry *prometheus.Registry) *Aggregate {
	metrics := promauto.With(registry)
	stats := &Aggregate{
		ActiveWindows: metrics.NewGauge(prometheus.GaugeOpts{
			Name: "push_active_windows", Help: "Open aggregation windows across all assigned partitions.",
		}),
		SealedWindows: metrics.NewCounter(prometheus.CounterOpts{
			Name: "push_sealed_windows_total", Help: "Non-empty windows closed by the receiver.",
		}),
		EffectiveDeals: metrics.NewCounter(prometheus.CounterOpts{
			Name: "push_effective_deals_total", Help: "Distinct trades in batches with successful reminder generation.",
		}),
		Duplicates: metrics.NewCounter(prometheus.CounterOpts{
			Name: "push_duplicates_total", Help: "Duplicate trades removed in batches with successful reminder generation.",
		}),
		Generated: metrics.NewCounterVec(prometheus.CounterOpts{
			Name: "push_generated_total", Help: "Reminders generated or abandoned due to a generation error in their batch.",
		}, []string{"result"}),
		GenerationFailedBatches: metrics.NewCounter(prometheus.CounterOpts{
			Name: "push_generation_failed_batches_total", Help: "Batches where grouping or reminder generation failed.",
		}),
		generateTime: metrics.NewHistogram(prometheus.HistogramOpts{
			Name: "push_generate_seconds", Help: "Time from earliest included trade ingestion to reminder generation.", Buckets: latencyBuckets,
		}),
		queues: make(map[<-chan []protocol.Record]struct{}),
	}
	stats.Generated.WithLabelValues("success")
	stats.Generated.WithLabelValues("error")
	metrics.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "push_window_queue_depth", Help: "Sealed batches waiting in partition send queues.",
	}, stats.windowQueueDepth)
	return stats
}

func (a *Aggregate) TrackWindowQueue(queue <-chan []protocol.Record) func() {
	a.queuesMu.Lock()
	a.queues[queue] = struct{}{}
	a.queuesMu.Unlock()
	return func() {
		a.queuesMu.Lock()
		delete(a.queues, queue)
		a.queuesMu.Unlock()
	}
}

func (a *Aggregate) windowQueueDepth() float64 {
	a.queuesMu.Lock()
	defer a.queuesMu.Unlock()

	var depth int
	for queue := range a.queues {
		depth += len(queue)
	}
	return float64(depth)
}

func (a *Aggregate) ObserveGenerate(ingestedAt, generatedAt time.Time) {
	observeLatency(a.generateTime, ingestedAt, generatedAt)
}

func observeLatency(histogram prometheus.Histogram, start, end time.Time) {
	if !start.IsZero() && !end.Before(start) {
		histogram.Observe(end.Sub(start).Seconds())
	}
}
