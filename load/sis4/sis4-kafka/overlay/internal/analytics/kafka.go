package analytics

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"time"

	"github.com/segmentio/kafka-go"
)

func NewWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		Async: false, MaxAttempts: 3, BatchSize: 100, BatchTimeout: 5 * time.Millisecond, ReadTimeout: time.Second, WriteTimeout: time.Second,
		AllowAutoTopicCreation: false}
}

type Producer struct{ Writer *kafka.Writer }

func (p *Producer) Record(ctx context.Context, e Event) error {
	if err := e.Validate(); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return p.Writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.ShortCode), Value: data, Time: e.ViewedAt})
}

func pause(ctx context.Context) bool {
	t := time.NewTimer(time.Duration(250+rand.IntN(750)) * time.Millisecond)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// Process one fetched message at a time. No later offset can overtake a failed write.
func Consume(ctx context.Context, brokers []string, topic, group string, store *Store) error {
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: group, MinBytes: 1, MaxBytes: 1e6,
		MaxWait: time.Second, CommitInterval: 0, StartOffset: kafka.FirstOffset})
	defer reader.Close()
	dlq := NewWriter(brokers, topic+".dlq")
	defer dlq.Close()
	for {
		message, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			processed.WithLabelValues("fetch_error").Inc()
			log.Printf("Kafka fetch: %v", err)
			if !pause(ctx) {
				return nil
			}
			continue
		}
		var event Event
		decodeErr := json.Unmarshal(message.Value, &event)
		if decodeErr == nil {
			decodeErr = event.Validate()
		}
		if decodeErr != nil {
			sendCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err = dlq.WriteMessages(sendCtx, kafka.Message{Key: message.Key, Value: message.Value, Headers: []kafka.Header{{Key: "reason", Value: []byte(decodeErr.Error())}}})
			cancel()
			if err != nil {
				return fmt.Errorf("DLQ failed, input offset not committed: %w", err)
			}
			processed.WithLabelValues("dead_letter").Inc()
		} else {
			for {
				applyCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
				inserted, applyErr := store.Apply(applyCtx, event)
				cancel()
				if applyErr == nil {
					if inserted {
						processed.WithLabelValues("applied").Inc()
						processingDelay.Observe(time.Since(event.ViewedAt).Seconds())
					} else {
						processed.WithLabelValues("duplicate").Inc()
					}
					break
				}
				if ctx.Err() != nil {
					return nil
				}
				processed.WithLabelValues("db_error").Inc()
				log.Printf("View processing, will retry same event: %v", applyErr)
				if !pause(ctx) {
					return nil
				}
			}
		}
		commitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = reader.CommitMessages(commitCtx, message)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Restart/rejoin instead of committing a later message. Replay is deduplicated by event_id.
			return fmt.Errorf("commit Kafka offset: %w", err)
		}
	}
}
