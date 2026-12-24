// writer reads decisions and saves them to PostgreSQL in batches.
package main

import (
	"context"
	"log/slog"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/JashRashne/PayStorm/internal/writer"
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
			writer.Save(db, log, func(ctx context.Context, bad []*kgo.Record) error {
				return client.ProduceSync(ctx, bad...).FirstErr()
			}))
	})
	loops.Go(func() error {
		return pipeline.Run(ctx, log, &pipeline.KafkaSource{Client: quarantined, MaxBatch: 100},
			func(ctx context.Context, batch []*kgo.Record) error {
				return db.SaveQuarantined(ctx, writer.QuarantineRows(batch))
			})
	})
	return loops.Wait()
}
