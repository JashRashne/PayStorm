package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ReadAll passes every message now in a topic to handle, in batches. It notes
// where each partition ends before it starts and stops there, so new messages
// cannot keep it running. It does not join a group or move anyone's position.
func ReadAll(ctx context.Context, brokers []string, topic string, handle func([]*kgo.Record) error) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return err
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := errors.Join(starts.Error(), ends.Error()); err != nil {
		return err
	}

	unfinished := map[int32]int64{} // partition -> the offset to stop at
	from := map[int32]kgo.Offset{}
	ends.Each(func(end kadm.ListedOffset) {
		start, _ := starts.Lookup(topic, end.Partition)
		if start.Offset < end.Offset {
			unfinished[end.Partition] = end.Offset
			from[end.Partition] = kgo.NewOffset().At(start.Offset)
		}
	})
	if len(unfinished) == 0 {
		return nil
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: from})

	for len(unfinished) > 0 {
		fetches := client.PollRecords(ctx, 5000)
		if err := fetches.Err(); err != nil {
			return err
		}
		var batch []*kgo.Record
		for _, rec := range fetches.Records() {
			end, ok := unfinished[rec.Partition]
			if !ok || rec.Offset >= end {
				continue
			}
			batch = append(batch, rec)
			if rec.Offset == end-1 {
				delete(unfinished, rec.Partition)
			}
		}
		if len(batch) > 0 {
			if err := handle(batch); err != nil {
				return err
			}
		}
	}
	return nil
}
