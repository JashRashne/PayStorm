package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Receipts reads single messages from the transactions topic. It never joins a
// consumer group, so it cannot disturb the screener's position.
type Receipts struct {
	Brokers []string
	Client  *kgo.Client
}

// ReadTransaction returns the message at one position, or nil if the topic has
// nothing there.
func (r Receipts) ReadTransaction(ctx context.Context, partition int32, offset int64) ([]byte, error) {
	// Check the range first. Reading past the end would wait for a message that
	// may never come.
	admin := kadm.NewClient(r.Client)
	starts, err := admin.ListStartOffsets(ctx, TransactionsTopic)
	if err != nil {
		return nil, err
	}
	ends, err := admin.ListEndOffsets(ctx, TransactionsTopic)
	if err != nil {
		return nil, err
	}
	start, ok := starts.Lookup(TransactionsTopic, partition)
	end, ok2 := ends.Lookup(TransactionsTopic, partition)
	if !ok || !ok2 {
		return nil, errors.Join(starts.Error(), ends.Error()) // nil: no such partition
	}
	if err := errors.Join(start.Err, end.Err); err != nil {
		return nil, err
	}
	if offset < start.Offset || offset >= end.Offset {
		return nil, nil
	}

	reader, err := kgo.NewClient(kgo.SeedBrokers(r.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			TransactionsTopic: {partition: kgo.NewOffset().At(offset)},
		}),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchMaxBytes(64<<10), kgo.FetchMaxPartitionBytes(64<<10))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	fetches := reader.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		if errors.Is(err, kerr.OffsetOutOfRange) {
			return nil, nil // deleted by retention a moment ago
		}
		return nil, err
	}
	for _, rec := range fetches.Records() {
		if rec.Offset == offset {
			return rec.Value, nil
		}
	}
	return nil, nil
}
