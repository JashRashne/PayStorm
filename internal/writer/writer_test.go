package writer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeStore refuses any batch that holds an amount of 666.
type fakeStore struct {
	saved map[string]bool
	calls int
	down  bool
}

func (f *fakeStore) Save(_ context.Context, rows []storage.Row) (storage.Result, error) {
	f.calls++
	if f.down {
		return storage.Result{}, errors.New("connection refused")
	}
	for _, r := range rows {
		if r.AmountMinor == 666 {
			return storage.Result{}, fmt.Errorf("%w: test", storage.ErrBadRow)
		}
	}
	for _, r := range rows {
		f.saved[r.TransactionID] = true
	}
	return storage.Result{Saved: int64(len(rows))}, nil
}

func decision(id int, amount int64) *kgo.Record {
	tx := payment.Transaction{
		RunID: "r1", TransactionID: fmt.Sprintf("019b4f00-0000-7000-8000-%012d", id), AccountID: "a", MerchantID: "m",
		Currency: "INR", AmountMinor: amount, EventTime: time.Unix(1_800_000_000, 0).UTC(), RuleVersion: 1,
	}
	b, _ := json.Marshal(payment.Decision{Accepted: payment.Accepted{Transaction: tx}, PayloadHash: tx.Hash(), Outcome: payment.Allow})
	return &kgo.Record{Offset: int64(id), Value: b}
}

func runSave(store storage.Store, batch []*kgo.Record, quarantineErr error) ([]*kgo.Record, error) {
	var bad []*kgo.Record
	err := Save(store, slog.New(slog.NewTextHandler(io.Discard, nil)), func(_ context.Context, r []*kgo.Record) error {
		bad = append(bad, r...)
		return quarantineErr
	})(context.Background(), batch)
	return bad, err
}

func TestBadRowsAreIsolated(t *testing.T) {
	var batch []*kgo.Record
	for i := range 1000 {
		amount := int64(100)
		if i == 137 || i == 900 {
			amount = 666
		}
		batch = append(batch, decision(i, amount))
	}
	batch = append(batch, &kgo.Record{Offset: 1000, Value: []byte("not json")})

	store := &fakeStore{saved: map[string]bool{}}
	bad, err := runSave(store, batch, nil)
	if err != nil || len(store.saved) != 998 || len(bad) != 3 {
		t.Fatalf("saved %d, quarantined %d, err %v", len(store.saved), len(bad), err)
	}
	if store.calls > 50 {
		t.Errorf("used %d database calls to find 2 bad rows", store.calls)
	}
}

func TestOutageQuarantinesNothing(t *testing.T) {
	bad, err := runSave(&fakeStore{down: true}, []*kgo.Record{decision(1, 100)}, nil)
	if err == nil || len(bad) != 0 {
		t.Fatalf("quarantined %d, err %v", len(bad), err)
	}
}

func TestFailedQuarantineFailsTheBatch(t *testing.T) {
	_, err := runSave(&fakeStore{saved: map[string]bool{}}, []*kgo.Record{decision(1, 666)}, errors.New("Kafka down"))
	if err == nil {
		t.Fatal("the batch would be committed with a message lost")
	}
}
