// writer reads decisions and saves them to PostgreSQL in batches.
package main

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("writer", run) }

func run(ctx context.Context, log *slog.Logger) error {
	db, err := storage.OpenPostgres(ctx, service.DatabaseURL(), 1)
	if err != nil {
		return err
	}
	defer db.Close()
	client, err := kafka.NewWorker(service.Brokers(), "paystorm-writer", kafka.DecisionsTopic)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	log.Info("Reading decisions", "event_type", "writer.ready")

	return pipeline.Run(ctx, &pipeline.KafkaSource{Client: client, MaxBatch: 5000}, save(db, log))
}

func save(store storage.Store, log *slog.Logger) pipeline.Handle {
	return func(ctx context.Context, batch []*kgo.Record) error {
		rows := make([]storage.Row, len(batch))
		for i, rec := range batch {
			d, err := payment.DecodeDecision(rec.Value)
			if err != nil {
				// Quarantine is the next slice. Until then, stop instead of skipping.
				return fmt.Errorf("decision at partition %d offset %d: %w", rec.Partition, rec.Offset, err)
			}
			rows[i] = storage.Row{Decision: d, Partition: rec.Partition, Offset: rec.Offset}
		}
		res, err := store.Save(ctx, rows)
		if err != nil {
			return err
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
