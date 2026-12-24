// Package storage saves decisions. The writer sees only the Store interface,
// so another database could be tried without changing the writer.
package storage

import (
	"context"

	"github.com/JashRashne/PayStorm/internal/payment"
)

// Row is a decision plus its place in the decisions topic.
type Row struct {
	payment.Decision
	Partition int32
	Offset    int64
}

// Result says what happened to a batch. Repeated counts rows that were already
// saved with the same content. Conflicts counts rows whose ID was already used
// with different content. A batch read twice counts its conflicts twice, but
// the conflicts table keeps each one once.
type Result struct {
	Saved, Repeated, Conflicts int64
}

type Store interface {
	// Save stores the whole batch or nothing. Saving a batch twice is safe.
	Save(ctx context.Context, rows []Row) (Result, error)
}
