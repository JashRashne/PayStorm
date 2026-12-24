// quarantine lists the messages that PayStorm could not process.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "FAILED:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(service.Brokers()...),
		kgo.ConsumeTopics(kafka.QuarantineTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return err
	}
	defer client.Close()

	// Note where each partition ends now, so the listing knows when to stop.
	admin := kadm.NewClient(client)
	starts, err := admin.ListStartOffsets(ctx, kafka.QuarantineTopic)
	if err == nil {
		err = starts.Error()
	}
	if err != nil {
		return err
	}
	ends, err := admin.ListEndOffsets(ctx, kafka.QuarantineTopic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return err
	}
	var left int64
	ends.Each(func(end kadm.ListedOffset) {
		start, _ := starts.Lookup(end.Topic, end.Partition)
		left += end.Offset - start.Offset
	})

	seen := map[string]bool{}
	for left > 0 {
		fetches := client.PollFetches(ctx)
		if err := fetches.Err(); err != nil {
			return err
		}
		for _, rec := range fetches.Records() {
			left--
			h := map[string]string{}
			for _, header := range rec.Headers {
				h[header.Key] = string(header.Value)
			}
			place := h[kafka.HeaderTopic] + "/" + h[kafka.HeaderPartition] + "/" + h[kafka.HeaderOffset]
			if seen[place] {
				continue // a crash can quarantine the same message twice
			}
			seen[place] = true
			fmt.Printf("%s (by %s)\n  reason:  %s\n  content: %.300q\n", place, h[kafka.HeaderService], h[kafka.HeaderReason], rec.Value)
		}
	}
	fmt.Printf("%d messages in quarantine\n", len(seen))
	return nil
}
