package repository

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"time"
)

var createStageDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "pastebin_create_stage_duration_seconds",
	Help:    "Repository stage duration. Transaction includes begin, SQL, commit and cleanup; excludes acquisition.",
	Buckets: []float64{0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.5, 0.75, 1, 2, 3, 5},
}, []string{"stage"})

func observeCreateStage(stage string, started time.Time) {
	createStageDuration.WithLabelValues(stage).Observe(time.Since(started).Seconds())
}
