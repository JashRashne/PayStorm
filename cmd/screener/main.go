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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Both count messages that are already stored in Kafka. A batch repeated after a
// crash is counted again, so these measure work done, not unique payments.
var (
	screened = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_screened_total", Help: "Decisions stored in Kafka.",
	})
	quarantined = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_quarantined_total", Help: "Messages moved to quarantine by this program.",
	})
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
			out := screen(batch, log)
			if err := client.ProduceSync(ctx, out...).FirstErr(); err != nil {
				return err
			}
			for _, rec := range out {
				if rec.Topic == kafka.DecisionsTopic {
					screened.Inc()
				} else {
					quarantined.Inc()
				}
			}
			return nil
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
