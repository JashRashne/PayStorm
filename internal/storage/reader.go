package storage

import (
	"context"
	"errors"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// SavedPayment is one row of the transactions table, as lookup shows it.
type SavedPayment struct {
	RunID         string    `json:"run_id"`
	TransactionID string    `json:"transaction_id"`
	AccountID     string    `json:"account_id"`
	MerchantID    string    `json:"merchant_id"`
	Currency      string    `json:"currency"`
	AmountMinor   int64     `json:"amount_minor"`
	EventTime     time.Time `json:"event_time"`
	RuleVersion   int       `json:"rule_version"`
	Decision      string    `json:"decision"`
	Reasons       []string  `json:"reasons"`
	AcceptedAt    time.Time `json:"accepted_at"`
	DecidedAt     time.Time `json:"decided_at"`
	SavedAt       time.Time `json:"saved_at"`
}

// Reader answers lookups. It has its own small set of connections, so lookups
// never compete with the writer for one.
type Reader struct{ pool *pgxpool.Pool }

// OpenReader does not connect yet. The API must start and accept payments even
// while PostgreSQL is down.
func OpenReader(ctx context.Context, url string, maxConns int32) (*Reader, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Reader{pool: pool}, nil
}

func (r *Reader) Close() { r.pool.Close() }

// FindPayment returns nil if the payment is not saved.
func (r *Reader) FindPayment(ctx context.Context, runID, transactionID string) (*SavedPayment, error) {
	var p SavedPayment
	err := r.pool.QueryRow(ctx, `
		SELECT run_id, transaction_id::text, account_id, merchant_id, currency, amount_minor,
			event_time, rule_version, decision, reasons, accepted_at, decided_at, saved_at
		FROM transactions WHERE run_id = $1 AND transaction_id = $2`, runID, transactionID).
		Scan(&p.RunID, &p.TransactionID, &p.AccountID, &p.MerchantID, &p.Currency, &p.AmountMinor,
			&p.EventTime, &p.RuleVersion, &p.Decision, &p.Reasons, &p.AcceptedAt, &p.DecidedAt, &p.SavedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	for _, t := range []*time.Time{&p.EventTime, &p.AcceptedAt, &p.DecidedAt, &p.SavedAt} {
		*t = t.UTC()
	}
	return &p, nil
}

// FindQuarantined returns nil if no quarantined message carries this ID.
func (r *Reader) FindQuarantined(ctx context.Context, runID, transactionID string) (*Quarantined, error) {
	var q Quarantined
	err := r.pool.QueryRow(ctx, `
		SELECT source_topic, source_partition, source_offset, service, reason, content
		FROM quarantine WHERE run_id = $1 AND transaction_id = $2
		ORDER BY recorded_at LIMIT 1`, runID, transactionID).
		Scan(&q.Topic, &q.Partition, &q.Offset, &q.Service, &q.Reason, &q.Content)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &q, nil
}

// EachPayment passes every saved row of a run to handle, for the checker. It
// returns how many conflicts the run has.
func (r *Reader) EachPayment(ctx context.Context, runID string, handle func(tx payment.Transaction, savedHash, outcome string, reasons []string)) (conflicts int, err error) {
	if err := r.pool.QueryRow(ctx, "SELECT count(*) FROM conflicts WHERE run_id = $1", runID).Scan(&conflicts); err != nil {
		return 0, err
	}
	rows, err := r.pool.Query(ctx, `
		SELECT run_id, transaction_id::text, account_id, merchant_id, currency, amount_minor,
			event_time, rule_version, encode(payload_hash, 'hex'), decision, reasons
		FROM transactions WHERE run_id = $1`, runID)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var tx payment.Transaction
		var hash, outcome string
		var reasons []string
		if err := rows.Scan(&tx.RunID, &tx.TransactionID, &tx.AccountID, &tx.MerchantID, &tx.Currency, &tx.AmountMinor,
			&tx.EventTime, &tx.RuleVersion, &hash, &outcome, &reasons); err != nil {
			return 0, err
		}
		handle(tx, hash, outcome, reasons)
	}
	return conflicts, rows.Err()
}
