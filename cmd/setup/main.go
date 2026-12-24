// setup creates the Kafka topics and database tables, then exits.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
)

func main() { service.Main("setup", run) }

func run(ctx context.Context, _ *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	partitions, err := service.EnvInt("KAFKA_PARTITIONS", 6)
	if err != nil {
		return err
	}
	copies, err := service.EnvInt("KAFKA_COPIES", 1)
	if err != nil {
		return err
	}
	if err := kafka.CreateTopics(ctx, service.Brokers(), int32(partitions), int16(copies)); err != nil {
		return fmt.Errorf("topics: %w", err)
	}
	if err := storage.ApplySchema(ctx, service.DatabaseURL()); err != nil {
		return fmt.Errorf("schema: %w", err)
	}
	return nil
}
