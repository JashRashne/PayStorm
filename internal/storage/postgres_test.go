package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
)

// Needs a real PostgreSQL: run "make test-db".
func TestSaveIsSafeToRepeat(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	if err := ApplySchema(ctx, url); err != nil {
		t.Fatal(err)
	}
	db, err := OpenPostgres(ctx, url, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	run := fmt.Sprintf("test-%d", time.Now().UnixNano())
	// Negative offsets cannot clash with real Kafka positions.
	base := -time.Now().UnixNano()
	t.Cleanup(func() {
		_, _ = db.pool.Exec(ctx, "DELETE FROM transactions WHERE run_id = $1", run)
		_, _ = db.pool.Exec(ctx, "DELETE FROM conflicts WHERE run_id = $1", run)
	})
	row := func(id int, amount, offset int64) Row {
		now := time.Now().UTC().Truncate(time.Microsecond)
		tx := payment.Transaction{
			RunID: run, TransactionID: fmt.Sprintf("019b4f00-0000-7000-8000-%012d", id),
			AccountID: "acc_1", MerchantID: "mer_1", Currency: "INR", AmountMinor: amount,
			EventTime: time.Unix(1_800_000_000, 0).UTC(), RuleVersion: 1,
		}
		return Row{Offset: base + offset, Decision: payment.Decision{
			Accepted:    payment.Accepted{Transaction: tx, AcceptedAt: now},
			PayloadHash: tx.Hash(), Outcome: payment.Allow, DecidedAt: now,
		}}
	}
	save := func(name string, want Result, rows ...Row) {
		t.Helper()
		got, err := db.Save(ctx, rows)
		if err != nil || got != want {
			t.Errorf("%s: got %+v, %v; want %+v", name, got, err, want)
		}
	}

	batch := []Row{row(1, 100, 0), row(2, 200, 1)}
	save("new batch", Result{Saved: 2}, batch...)
	save("same batch after a crash", Result{Repeated: 2}, batch...)
	save("repeat inside one batch", Result{Saved: 1, Repeated: 1}, row(3, 300, 2), row(3, 300, 3))
	save("same ID, other amount", Result{Conflicts: 1}, row(1, 999, 4))
	save("that conflict again", Result{Conflicts: 1}, row(1, 999, 4))

	// PostgreSQL text cannot hold a zero byte, but JSON can carry one.
	bad := row(5, 500, 6)
	bad.Reasons = []string{"\x00"}
	if _, err := db.Save(ctx, []Row{row(4, 400, 5), bad}); !errors.Is(err, ErrBadRow) {
		t.Errorf("bad row: got %v, want ErrBadRow", err)
	}

	var saved, conflicts, amount int64
	err = db.pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM transactions WHERE run_id = $1),
		(SELECT count(*) FROM conflicts WHERE run_id = $1),
		(SELECT amount_minor FROM transactions WHERE run_id = $1 AND transaction_id = $2)`,
		run, batch[0].TransactionID).Scan(&saved, &conflicts, &amount)
	if err != nil || saved != 3 || conflicts != 1 || amount != 100 {
		t.Errorf("saved=%d conflicts=%d first amount=%d err=%v", saved, conflicts, amount, err)
	}
}
