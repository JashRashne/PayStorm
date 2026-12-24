// screener reads transactions, applies the rules, and publishes decisions.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/screening"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("screener", run) }

func run(ctx context.Context, log *slog.Logger) error {
	client, err := kafka.NewWorker(service.Brokers(), "paystorm-screener", kafka.TransactionsTopic)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	log.Info("Reading transactions", "event_type", "screener.ready")

	return pipeline.Run(ctx, &pipeline.KafkaSource{Client: client, MaxBatch: 5000},
		func(ctx context.Context, batch []*kgo.Record) error {
			decisions := make([]*kgo.Record, len(batch))
			for i, rec := range batch {
				d, err := decide(rec)
				if err != nil {
					// Quarantine is the next slice. Until then, stop instead of skipping.
					return fmt.Errorf("transaction at partition %d offset %d: %w", rec.Partition, rec.Offset, err)
				}
				decisions[i] = d
			}
			// Returns only when Kafka has confirmed or refused every decision.
			return client.ProduceSync(ctx, decisions...).FirstErr()
		})
}

func decide(rec *kgo.Record) (*kgo.Record, error) {
	accepted, err := payment.DecodeAccepted(rec.Value)
	if err != nil {
		return nil, err
	}
	outcome, reasons, err := screening.Screen(accepted.Transaction)
	if err != nil {
		return nil, err
	}
	value, err := json.Marshal(payment.Decision{
		Accepted: accepted, PayloadHash: accepted.Hash(),
		Outcome: outcome, Reasons: reasons,
		DecidedAt: time.Now().UTC().Truncate(time.Microsecond),
	})
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: kafka.DecisionsTopic, Key: rec.Key, Value: value}, nil
}
