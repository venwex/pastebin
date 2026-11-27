package repository

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"time"
)

var readFallbacks = promauto.NewCounter(prometheus.CounterOpts{
	Name: "pastebin_read_fallback_total",
	Help: "Read-pool misses followed by a primary lookup; read pool can target primary in baseline mode.",
})

var readStages = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "pastebin_read_stage_duration_seconds",
	Help:    "GET connection acquisition and QueryRow Scan duration, including client/server exchange.",
	Buckets: []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1, 2, 3, 5},
}, []string{"source", "stage"})

func observeReadStage(source, stage string, started time.Time) {
	readStages.WithLabelValues(source, stage).Observe(time.Since(started).Seconds())
}
