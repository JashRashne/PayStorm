// rebuild fills a separate database from the decisions kept in Kafka. It never
// writes to the live database.
//
// It works on an empty database, or on a restored backup: rows that are already
// there are skipped, and whatever the backup missed is added.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/JashRashne/PayStorm/internal/writer"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("rebuild", run) }

func run(ctx context.Context, log *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	url := service.Env("REBUILD_DATABASE_URL", "")
	target, err := pgxpool.ParseConfig(url)
	if err != nil {
		return err
	}
	if name := target.ConnConfig.Database; !strings.HasPrefix(name, "paystorm_") {
		return fmt.Errorf("refusing to write to database %q: the name must start with paystorm_", name)
	}
	if err := storage.ApplySchema(ctx, url); err != nil {
		return err
	}
	db, err := storage.OpenPostgres(ctx, url, 1)
	if err != nil {
		return err
	}
	defer db.Close()

	// A bad decision is already in the quarantine topic, which is read below.
	save := writer.Save(db, log, func(context.Context, []*kgo.Record) error { return nil })
	count := 0
	err = kafka.ReadAll(ctx, service.Brokers(), kafka.DecisionsTopic, func(batch []*kgo.Record) error {
		count += len(batch)
		return save(ctx, batch)
	})
	if err != nil {
		return fmt.Errorf("decisions: %w", err)
	}
	err = kafka.ReadAll(ctx, service.Brokers(), kafka.QuarantineTopic, func(batch []*kgo.Record) error {
		return db.SaveQuarantined(ctx, writer.QuarantineRows(batch))
	})
	if err != nil {
		return fmt.Errorf("quarantine: %w", err)
	}
	log.Info("Rebuild finished", "event_type", "rebuild.finished", "decisions_read", count)
	return nil
}
