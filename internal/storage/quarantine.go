package storage

import (
	"context"
	"strings"

	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/jackc/pgx/v5"
)

// Quarantined is a message that could not be processed, and where it came from.
type Quarantined struct {
	Topic     string
	Partition int32
	Offset    int64
	Service   string
	Reason    string
	Content   []byte
}

// SaveQuarantined copies quarantined messages into PostgreSQL so that lookup
// can find them. The Kafka topic stays the original. Saving one twice is safe.
//
// The content is stored as raw bytes, because PostgreSQL refusing it as text
// may be why it is here.
func (p *Postgres) SaveQuarantined(ctx context.Context, items []Quarantined) error {
	batch := &pgx.Batch{}
	for _, q := range items {
		var runID, transactionID *string // stay NULL if the message has no readable ID
		if run, id, ok := payment.IDsIn(q.Content); ok {
			runID, transactionID = &run, &id
		}
		content := q.Content
		if content == nil {
			content = []byte{}
		}
		batch.Queue(`
			INSERT INTO quarantine (source_topic, source_partition, source_offset, service, reason, content, run_id, transaction_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`,
			safeText(q.Topic), q.Partition, q.Offset, safeText(q.Service), safeText(q.Reason), content, runID, transactionID)
	}
	return p.pool.SendBatch(ctx, batch).Close()
}

// safeText removes what PostgreSQL text cannot hold.
func safeText(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "?")
}
