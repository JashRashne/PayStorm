// Package writer turns decision messages into saved rows. The writer program and
// the rebuild tool share it, so a rebuilt database follows the same rules.
package writer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/pipeline"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	saved = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_saved_total", Help: "New rows committed to PostgreSQL.",
	})
	repeated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_repeated_total", Help: "Decisions skipped because the payment was already saved.",
	})
	conflicts = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_conflicts_total", Help: "IDs reused with different content.",
	})
	quarantined = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_quarantined_total", Help: "Messages moved to quarantine by this program.",
	})
)

// QuarantineRows turns quarantine messages into rows for lookup.
func QuarantineRows(batch []*kgo.Record) []storage.Quarantined {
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

// Save stores every decision it can and quarantines the rest. It succeeds only
// when each message in the batch is safe in one of those two places.
func Save(store storage.Store, log *slog.Logger, quarantine func(context.Context, []*kgo.Record) error) pipeline.Handle {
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
		saved.Add(float64(res.Saved))
		repeated.Add(float64(res.Repeated))
		conflicts.Add(float64(res.Conflicts))
		quarantined.Add(float64(len(bad)))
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
