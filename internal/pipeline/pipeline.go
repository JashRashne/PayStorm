// Package pipeline holds the loop that the screening worker and the database
// writer share. Its order of steps is what makes a crash safe.
package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Source is where batches come from. *KafkaSource is the real one.
type Source interface {
	Poll(ctx context.Context) ([]*kgo.Record, error)
	Commit(ctx context.Context, batch []*kgo.Record) error
}

// Handle must return nil only when the whole batch is safely stored in the
// next place (Kafka decisions, or PostgreSQL).
type Handle func(ctx context.Context, batch []*kgo.Record) error

const batchTimeout = 30 * time.Second

// Run reads a batch, stores the result, and only then commits the position.
//
// If the process dies before the commit, the next one reads the same batch
// again. That repeats work but never loses it: "at-least-once" processing.
// Committing first would be the opposite, and could skip a payment forever.
//
// Any error stops the loop without committing. The container restarts and
// tries the same batch again.
func Run(ctx context.Context, src Source, handle Handle) error {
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
		if err := runBatch(ctx, src, handle, batch); err != nil {
			return err
		}
	}
}

func runBatch(ctx context.Context, src Source, handle Handle, batch []*kgo.Record) error {
	// A stop request should not cut a batch in half, so ignore it here.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	defer cancel()
	if err := handle(ctx, batch); err != nil {
		return fmt.Errorf("store batch: %w", err)
	}
	if err := src.Commit(ctx, batch); err != nil {
		return fmt.Errorf("commit position: %w", err)
	}
	return nil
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
