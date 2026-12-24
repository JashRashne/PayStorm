// writer reads decisions and saves them to PostgreSQL in batches.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"
)

func main() { service.Main("writer", run) }

func run(ctx context.Context, log *slog.Logger) error {
	db, err := storage.OpenPostgres(ctx, service.DatabaseURL(), 2)
	if err != nil {
		return err
	}
	defer db.Close()
	client, err := kafka.NewWorker(service.Brokers(), "paystorm-writer", kafka.DecisionsTopic)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	quarantined, err := kafka.NewWorker(service.Brokers(), "paystorm-quarantine-writer", kafka.QuarantineTopic)
	if err != nil {
		return err
	}
	defer quarantined.CloseAllowingRebalance()
	log.Info("Reading decisions and quarantine", "event_type", "writer.ready")

	// Two independent loops. If either one fails, both stop and the program
	// restarts.
	loops, ctx := errgroup.WithContext(ctx)
	loops.Go(func() error {
		return pipeline.Run(ctx, log, &pipeline.KafkaSource{Client: client, MaxBatch: 5000},
			save(db, log, func(ctx context.Context, bad []*kgo.Record) error {
				return client.ProduceSync(ctx, bad...).FirstErr()
			}))
	})
	loops.Go(func() error {
		return pipeline.Run(ctx, log, &pipeline.KafkaSource{Client: quarantined, MaxBatch: 100},
			func(ctx context.Context, batch []*kgo.Record) error {
				return db.SaveQuarantined(ctx, quarantineRows(batch))
			})
	})
	return loops.Wait()
}

func quarantineRows(batch []*kgo.Record) []storage.Quarantined {
	rows := make([]storage.Quarantined, len(batch))
	for i, rec := range batch {
		topic, partition, offset, from, reason, err := kafka.Origin(rec)
		if err != nil {
			// Not written by PayStorm. Keep it anyway, under its own position.
			topic, partition, offset, from, reason = rec.Topic, rec.Partition, rec.Offset, "unknown", "no source position"
		}
		rows[i] = storage.Quarantined{Topic: topic, Partition: partition, Offset: offset, Service: from, Reason: reason, Content: rec.Value}
	}
	return rows
}

// save stores every decision it can and quarantines the rest. It succeeds only
// when each message in the batch is safe in one of those two places.
func save(store storage.Store, log *slog.Logger, quarantine func(context.Context, []*kgo.Record) error) pipeline.Handle {
	return func(ctx context.Context, batch []*kgo.Record) error {
		rows := make([]storage.Row, 0, len(batch))
		source := make(map[position]*kgo.Record, len(batch))
		var bad []*kgo.Record
		reject := func(rec *kgo.Record, err error) {
			kafka.LogQuarantined(log, rec, err)
			bad = append(bad, kafka.QuarantineRecord("writer", rec, err))
		}
		for _, rec := range batch {
			d, err := payment.DecodeDecision(rec.Value)
			if err != nil {
				reject(rec, err)
				continue
			}
			rows = append(rows, storage.Row{Decision: d, Partition: rec.Partition, Offset: rec.Offset})
			source[position{rec.Partition, rec.Offset}] = rec
		}
		res, err := saveGood(ctx, store, rows, func(r storage.Row, err error) {
			reject(source[position{r.Partition, r.Offset}], err)
		})
		if err != nil {
			return err
		}
		if len(bad) > 0 {
			if err := quarantine(ctx, bad); err != nil {
				return fmt.Errorf("quarantine: %w", err)
			}
		}
		if res.Repeated > 0 {
			log.Info("Skipped payments that were already saved", "event_type", "writer.repeated", "count", res.Repeated)
		}
		if res.Conflicts > 0 {
			log.Error("An ID was reused with different content", "event_type", "writer.conflict", "count", res.Conflicts)
		}
		return nil
	}
}

type position struct {
	partition int32
	offset    int64
}

// saveGood saves a batch. If the database refuses a row, it splits the batch in
// half and tries each half, until each bad row is alone. One bad row among 5,000
// takes about 25 tries to find, not 5,000. Every other row is still saved.
func saveGood(ctx context.Context, store storage.Store, rows []storage.Row, reject func(storage.Row, error)) (storage.Result, error) {
	if len(rows) == 0 {
		return storage.Result{}, nil
	}
	res, err := store.Save(ctx, rows)
	if err == nil || !errors.Is(err, storage.ErrBadRow) {
		return res, err
	}
	if len(rows) == 1 {
		reject(rows[0], err)
		return storage.Result{}, nil
	}
	half := len(rows) / 2
	left, err := saveGood(ctx, store, rows[:half], reject)
	if err != nil {
		return left, err
	}
	right, err := saveGood(ctx, store, rows[half:], reject)
	return storage.Result{
		Saved:     left.Saved + right.Saved,
		Repeated:  left.Repeated + right.Repeated,
		Conflicts: left.Conflicts + right.Conflicts,
	}, err
}
