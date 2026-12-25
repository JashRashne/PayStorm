// Package pipeline holds the loop that the screening worker and the database
// writer share. Its order of steps is what makes a crash safe.
package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	stepSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "paystorm_batch_step_duration_seconds",
		Help:    "Time to store one batch (with retries), or to commit its position.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30},
	}, []string{"step"})
	batchMessages = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "paystorm_batch_messages", Help: "Messages in one batch.",
		Buckets: []float64{1, 10, 50, 100, 250, 500, 1000, 2500, 5000},
	})
)

// Source is where batches come from. *KafkaSource is the real one.
type Source interface {
	Poll(ctx context.Context) ([]*kgo.Record, error)
	Commit(ctx context.Context, batch []*kgo.Record) error
}

// Handle must return nil only when the whole batch is safely stored in the
// next place (Kafka decisions, or PostgreSQL). It must move messages that can
// never succeed to quarantine itself, so any error it returns is worth a retry.
type Handle func(ctx context.Context, batch []*kgo.Record) error

const (
	batchTimeout = 30 * time.Second
	maxAttempts  = 5
)

// firstDelay doubles after each failed attempt: 0.25, 0.5, 1, then 2 seconds.
// Growing waits give a struggling database room to recover.
var firstDelay = 250 * time.Millisecond

// Run reads a batch, stores the result, and only then commits the position.
//
// If the process dies before the commit, the next one reads the same batch
// again. That repeats work but never loses it: "at-least-once" processing.
// Committing first would be the opposite, and could skip a payment forever.
//
// A failed batch is retried a few times. If it still fails, something is down
// and not just slow, so the loop stops without committing. The container
// restarts and reads the same batch again. An outage therefore never sends
// good payments to quarantine.
func Run(ctx context.Context, log *slog.Logger, src Source, handle Handle) error {
	for {
		batch, err := src.Poll(ctx)
		if ctx.Err() != nil {
			return nil // asked to stop; anything just read stays uncommitted
		}
		if err != nil {
			return fmt.Errorf("read batch: %w", err)
		}
		if len(batch) == 0 {
			continue
		}
		if err := runBatch(ctx, log, src, handle, batch); err != nil {
			return err
		}
	}
}

func runBatch(ctx context.Context, log *slog.Logger, src Source, handle Handle, batch []*kgo.Record) error {
	// A stop request should not cut a batch in half, so ignore it here.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()
	batchMessages.Observe(float64(len(batch)))
	started := time.Now()
	if err := withRetries(ctx, log, func() error { return handle(ctx, batch) }); err != nil {
		return fmt.Errorf("store batch: %w", err)
	}
	stepSeconds.WithLabelValues("store").Observe(time.Since(started).Seconds())
	if os.Getenv("CRASH_BEFORE_COMMIT") == "1" { // only the crash test sets this
		log.Error("Crashing on purpose", "event_type", "pipeline.test_crash", "batch", len(batch))
		os.Exit(3)
	}
	started = time.Now()
	if err := src.Commit(ctx, batch); err != nil {
		return fmt.Errorf("commit position: %w", err)
	}
	stepSeconds.WithLabelValues("commit").Observe(time.Since(started).Seconds())
	return nil
}

func withRetries(ctx context.Context, log *slog.Logger, try func() error) error {
	delay := firstDelay
	for attempt := 1; ; attempt++ {
		err := try()
		if err == nil || attempt == maxAttempts || ctx.Err() != nil {
			return err
		}
		log.Warn("Batch failed, trying again", "event_type", "pipeline.retry",
			"attempt", attempt, "wait_ms", delay.Milliseconds(), "error", err.Error())
		select {
		case <-ctx.Done():
			return err
		case <-time.After(delay):
		}
		delay *= 2
	}
}

// KafkaSource reads batches from a consumer group.
type KafkaSource struct {
	Client   *kgo.Client
	MaxBatch int
}

func (s *KafkaSource) Poll(ctx context.Context) ([]*kgo.Record, error) {
	// The previous batch is finished, so partitions may move now.
	s.Client.AllowRebalance()
	fetches := s.Client.PollRecords(ctx, s.MaxBatch)
	if err := fetches.Err(); err != nil {
		return nil, err
	}
	return fetches.Records(), nil
}

func (s *KafkaSource) Commit(ctx context.Context, batch []*kgo.Record) error {
	return s.Client.CommitRecords(ctx, batch...)
}
