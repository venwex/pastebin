package analytics

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"pastebin/internal/models"
	"pastebin/internal/service"
)

type Event struct {
	Version   int       `json:"version"`
	ID        string    `json:"event_id"`
	ShortCode string    `json:"short_code"`
	ViewedAt  time.Time `json:"viewed_at"`
}

func (e Event) Validate() error {
	id, err := uuid.Parse(e.ID)
	if err != nil || id == uuid.Nil || e.Version != 1 || e.ViewedAt.IsZero() || len(e.ShortCode) != 8 {
		return fmt.Errorf("invalid view event")
	}
	for _, c := range e.ShortCode {
		if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z') {
			return fmt.Errorf("invalid short code")
		}
	}
	return nil
}

type Sink interface {
	Record(context.Context, Event) error
}

var submissions = promauto.NewCounterVec(prometheus.CounterOpts{Name: "pastebin_view_submissions_total", Help: "View submissions: accepted or failed/ambiguous, by mode."}, []string{"mode", "result"})
var submissionDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{Name: "pastebin_view_submission_duration_seconds", Help: "Synchronous database write or Kafka acknowledgement latency.", Buckets: prometheus.DefBuckets}, []string{"mode"})
var processed = promauto.NewCounterVec(prometheus.CounterOpts{Name: "pastebin_view_processing_total", Help: "View processing outcomes."}, []string{"result"})
var processingDelay = promauto.NewHistogram(prometheus.HistogramOpts{Name: "pastebin_view_processing_delay_seconds", Help: "Time from event creation until first successful database processing.", Buckets: []float64{.01, .05, .1, .5, 1, 5, 10, 30, 60, 300, 900}})

type trackedService struct {
	service.Service
	sink Sink
	mode string
}

func Track(svc service.Service, sink Sink, mode string) service.Service {
	return &trackedService{Service: svc, sink: sink, mode: mode}
}
func (s *trackedService) GetPaste(ctx context.Context, code string) (*models.Paste, error) {
	paste, err := s.Service.GetPaste(ctx, code)
	if err != nil {
		return nil, err
	}
	event := Event{Version: 1, ID: uuid.NewString(), ShortCode: paste.ShortCode, ViewedAt: time.Now().UTC()}
	recordCtx, cancel := context.WithTimeout(ctx, time.Second)
	started := time.Now()
	err = s.sink.Record(recordCtx, event)
	cancel()
	submissionDuration.WithLabelValues(s.mode).Observe(time.Since(started).Seconds())
	result := "accepted"
	if err != nil {
		result = "failed_or_unknown"
	}
	submissions.WithLabelValues(s.mode, result).Inc()
	// Analytics is best effort. Failed publication must not hide an available paste.
	return paste, nil
}

type Store struct{ Pool *pgxpool.Pool }

func (s *Store) Record(ctx context.Context, e Event) error { _, err := s.Apply(ctx, e); return err }
func (s *Store) Apply(ctx context.Context, e Event) (bool, error) {
	if err := e.Validate(); err != nil {
		return false, err
	}
	// One SQL statement: event deduplication and increment commit atomically.
	result, err := s.Pool.Exec(ctx, `
 WITH accepted AS (
   INSERT INTO processed_view_events(event_id,short_code,viewed_at)
   VALUES($1,$2,$3) ON CONFLICT(event_id) DO NOTHING RETURNING short_code
 )
 INSERT INTO paste_view_counts(short_code,views,updated_at)
 SELECT short_code,1,now() FROM accepted
 ON CONFLICT(short_code) DO UPDATE SET views=paste_view_counts.views+1,updated_at=now()
 `, e.ID, e.ShortCode, e.ViewedAt)
	if err != nil {
		return false, err
	}
	return result.RowsAffected() == 1, nil
}
