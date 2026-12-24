// quarantine lists the messages that PayStorm could not process.
package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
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
	seen := map[string]bool{}
	err := kafka.ReadAll(ctx, service.Brokers(), kafka.QuarantineTopic, func(batch []*kgo.Record) error {
		for _, rec := range batch {
			topic, partition, offset, from, reason, err := kafka.Origin(rec)
			if err != nil {
				topic, partition, offset, from, reason = rec.Topic, rec.Partition, rec.Offset, "unknown", "no source position"
			}
			place := fmt.Sprintf("%s/%d/%d", topic, partition, offset)
			if seen[place] {
				continue // a crash can quarantine the same message twice
			}
			seen[place] = true
			fmt.Printf("%s (by %s)\n  reason:  %s\n  content: %.300q\n", place, from, reason, rec.Value)
		}
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Printf("%d messages in quarantine\n", len(seen))
	return nil
}
