package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// WaitUntilRead waits until each group has committed everything in its topic.
// The order matters: list a group after the groups that feed it.
func WaitUntilRead(ctx context.Context, brokers []string, groups ...string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	admin := kadm.NewClient(client)
	for _, group := range groups {
		for {
			left, err := Backlog(ctx, admin, group)
			if err == nil && left == 0 {
				break
			}
			select {
			case <-ctx.Done():
				if err != nil {
					return fmt.Errorf("%s: %w", group, err)
				}
				return fmt.Errorf("%s has %d messages left", group, left)
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	return nil
}

// Backlog counts the messages that a group has not finished yet.
func Backlog(ctx context.Context, admin *kadm.Client, group string) (int64, error) {
	topic := GroupTopic[group]
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	if err := ends.Error(); err != nil {
		return 0, err
	}
	committed, err := admin.FetchOffsets(ctx, group)
	if err != nil {
		return 0, err
	}
	if err := committed.Error(); err != nil {
		return 0, err
	}
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, err
	}
	var left int64
	ends.Each(func(end kadm.ListedOffset) {
		at, ok := committed.Lookup(topic, end.Partition)
		position := at.At
		if !ok || position < 0 { // never committed, so everything is unread
			start, _ := starts.Lookup(topic, end.Partition)
			position = start.Offset
		}
		left += max(0, end.Offset-position)
	})
	return left, nil
}
