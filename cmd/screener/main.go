// screener reads transactions, applies the rules, and publishes decisions.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/JashRashne/PayStorm/internal/health"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/screening"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("screener", run) }

func run(ctx context.Context, log *slog.Logger) error {
	client, err := kafka.NewWorker(service.Brokers(), kafka.ScreenerGroup, kafka.TransactionsTopic)
	if err != nil {
		return err
	}
	defer client.CloseAllowingRebalance()
	stopHealth, err := health.Serve(service.HealthAddr(), log, health.Checks{
		"kafka": func(ctx context.Context) error { return kafka.Ping(ctx, client) },
	})
	if err != nil {
		return err
	}
	defer stopHealth()
	log.Info("Reading transactions", "event_type", "screener.ready")

	return pipeline.Run(ctx, log, &pipeline.KafkaSource{Client: client, MaxBatch: 5000},
		func(ctx context.Context, batch []*kgo.Record) error {
			// Returns only when Kafka has confirmed or refused every message.
			return client.ProduceSync(ctx, screen(batch, log)...).FirstErr()
		})
}

// screen turns every transaction into exactly one message: a decision, or a
// quarantine message if it cannot be read. Nothing is skipped.
func screen(batch []*kgo.Record, log *slog.Logger) []*kgo.Record {
	out := make([]*kgo.Record, len(batch))
	for i, rec := range batch {
		d, err := decide(rec)
		if err != nil {
			kafka.LogQuarantined(log, rec, err)
			d = kafka.QuarantineRecord("screener", rec, err)
		}
		out[i] = d
	}
	return out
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
