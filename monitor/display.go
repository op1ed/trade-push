package monitor

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Display struct {
	Results *prometheus.CounterVec
	latency prometheus.Histogram
}

func NewDisplay(registry *prometheus.Registry) *Display {
	metrics := promauto.With(registry)
	stats := &Display{
		Results: metrics.NewCounterVec(prometheus.CounterOpts{
			Name: "push_display_total", Help: "Reminder consumer results.",
		}, []string{"result"}),
		latency: metrics.NewHistogram(prometheus.HistogramOpts{
			Name: "push_display_seconds", Help: "Time from reminder generation until insertion into the display database.", Buckets: latencyBuckets,
		}),
	}
	for _, result := range []string{"success", "replay", "invalid", "error"} {
		stats.Results.WithLabelValues(result)
	}
	return stats
}

func (d *Display) ObserveAvailable(generatedAt, availableAt time.Time) {
	d.Results.WithLabelValues("success").Inc()
	observeLatency(d.latency, generatedAt, availableAt)
}
