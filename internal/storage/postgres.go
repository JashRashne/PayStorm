package storage

import (
	"context"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// ApplySchema creates any missing table.
func ApplySchema(ctx context.Context, url string) error {
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	_, err = conn.Exec(ctx, schema)
	return err
}

// Each connection gets a private staging table that empties at every commit.
const createStaging = `
CREATE TEMP TABLE IF NOT EXISTS staging (
    kafka_partition integer, kafka_offset bigint,
    run_id text, transaction_id uuid, account_id text, merchant_id text,
    currency text, amount_minor bigint, event_time timestamptz,
    rule_version integer, payload_hash bytea, decision text, reasons text[],
    accepted_at timestamptz, decided_at timestamptz, message jsonb
) ON COMMIT DELETE ROWS`

var stagingColumns = []string{
	"kafka_partition", "kafka_offset",
	"run_id", "transaction_id", "account_id", "merchant_id",
	"currency", "amount_minor", "event_time",
	"rule_version", "payload_hash", "decision", "reasons",
	"accepted_at", "decided_at", "message",
}

// ON CONFLICT DO NOTHING skips IDs that are already saved, including an ID
// that appears twice in the same batch. Sorting by ID makes two writers take
// row locks in the same order, so they cannot deadlock.
const insertNew = `
INSERT INTO transactions (run_id, transaction_id, account_id, merchant_id,
    currency, amount_minor, event_time, rule_version, payload_hash, decision,
    reasons, accepted_at, decided_at)
SELECT run_id, transaction_id, account_id, merchant_id,
    currency, amount_minor, event_time, rule_version, payload_hash, decision,
    reasons, accepted_at, decided_at
FROM staging
ORDER BY run_id, transaction_id, kafka_partition, kafka_offset
ON CONFLICT (run_id, transaction_id) DO NOTHING`

// Skipping is only right when the content is the same, so compare it.
const differs = `
FROM staging s JOIN transactions t USING (run_id, transaction_id)
WHERE t.payload_hash <> s.payload_hash
   OR t.decision <> s.decision
   OR t.reasons <> s.reasons`

const recordConflicts = `
INSERT INTO conflicts (kafka_partition, kafka_offset, run_id, transaction_id, message)
SELECT s.kafka_partition, s.kafka_offset, run_id, transaction_id, s.message` + differs + `
ON CONFLICT DO NOTHING`

type Postgres struct{ pool *pgxpool.Pool }

func OpenPostgres(ctx context.Context, url string, maxConns int32) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = maxConns
	cfg.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		_, err := c.Exec(ctx, createStaging)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) Close() { p.pool.Close() }

// Ping reports whether PostgreSQL answers.
func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

// Save bulk loads the batch with COPY, then moves the new rows into the main
// table. It is one database transaction, so a crash leaves all of it or none.
func (p *Postgres) Save(ctx context.Context, rows []Row) (Result, error) {
	var res Result
	values := make([][]any, len(rows))
	for i, r := range rows {
		hash, err := hex.DecodeString(r.PayloadHash)
		if err != nil {
			return res, fmt.Errorf("%w: payload hash: %w", ErrBadRow, err)
		}
		message, err := json.Marshal(r.Decision)
		if err != nil {
			return res, err
		}
		reasons := r.Reasons
		if reasons == nil {
			reasons = []string{}
		}
		values[i] = []any{
			r.Partition, r.Offset,
			r.RunID, r.TransactionID, r.AccountID, r.MerchantID,
			r.Currency, r.AmountMinor, r.EventTime,
			r.RuleVersion, hash, string(r.Outcome), reasons,
			r.AcceptedAt, r.DecidedAt, message,
		}
	}

	err := pgx.BeginFunc(ctx, p.pool, func(tx pgx.Tx) error {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"staging"}, stagingColumns, pgx.CopyFromRows(values)); err != nil {
			return fmt.Errorf("copy: %w", err)
		}
		inserted, err := tx.Exec(ctx, insertNew)
		if err != nil {
			return fmt.Errorf("insert: %w", err)
		}
		res.Saved = inserted.RowsAffected()
		if res.Saved == int64(len(rows)) {
			return nil // everything was new, so there is nothing to compare
		}
		if err := tx.QueryRow(ctx, "SELECT count(*)"+differs).Scan(&res.Conflicts); err != nil {
			return fmt.Errorf("compare: %w", err)
		}
		if res.Conflicts > 0 {
			if _, err := tx.Exec(ctx, recordConflicts); err != nil {
				return fmt.Errorf("record conflicts: %w", err)
			}
		}
		res.Repeated = int64(len(rows)) - res.Saved - res.Conflicts
		return nil
	})
	if err != nil {
		// SQLSTATE class 22 is invalid data and class 23 is a broken constraint.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23")) {
			err = fmt.Errorf("%w: %w", ErrBadRow, err)
		}
		return Result{}, err
	}
	return res, nil
}
