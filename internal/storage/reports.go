package storage

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

// Amounts are always grouped by currency. Adding rupees to dollars gives a
// number that means nothing.

type DecisionTotal struct {
	Decision    string `json:"decision"`
	Currency    string `json:"currency"`
	Payments    int64  `json:"payments"`
	AmountMinor int64  `json:"amount_minor"`
}

type MerchantTotal struct {
	MerchantID  string `json:"merchant_id"`
	Currency    string `json:"currency"`
	Payments    int64  `json:"payments"`
	AmountMinor int64  `json:"amount_minor"`
	Blocked     int64  `json:"blocked"`
}

// DecisionTotals counts one run's payments by decision.
func (r *Reader) DecisionTotals(ctx context.Context, runID string) ([]DecisionTotal, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT decision, currency, count(*), sum(amount_minor)::bigint
		FROM transactions WHERE run_id = $1
		GROUP BY decision, currency ORDER BY decision, currency`, runID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[DecisionTotal])
}

// MerchantTotals sums one run's payments by merchant, busiest first. The window
// includes from and excludes to, so back-to-back windows never count a payment
// twice.
func (r *Reader) MerchantTotals(ctx context.Context, runID string, from, to time.Time, limit int) ([]MerchantTotal, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT merchant_id, currency, count(*), sum(amount_minor)::bigint,
			count(*) FILTER (WHERE decision = 'BLOCK')
		FROM transactions WHERE run_id = $1 AND event_time >= $2 AND event_time < $3
		GROUP BY merchant_id, currency
		ORDER BY count(*) DESC, merchant_id, currency LIMIT $4`, runID, from, to, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[MerchantTotal])
}
