// Package kafka holds the Kafka settings that decide whether data is safe.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TransactionsTopic = "paystorm.transactions"
	DecisionsTopic    = "paystorm.decisions"
	QuarantineTopic   = "paystorm.quarantine"

	ScreenerGroup   = "paystorm-screener"
	WriterGroup     = "paystorm-writer"
	QuarantineGroup = "paystorm-quarantine-writer"
)

// GroupTopic says which topic each group reads.
var GroupTopic = map[string]string{
	ScreenerGroup:   TransactionsTopic,
	WriterGroup:     DecisionsTopic,
	QuarantineGroup: QuarantineTopic,
}

// NewProducer returns a client that calls a write done only when every in-sync
// copy has it (acks=all). franz-go also makes producers idempotent by default,
// so its own internal retries cannot store a record twice.
func NewProducer(brokers []string, maxBuffered int) (*kgo.Client, error) {
	return kgo.NewClient(producerOpts(brokers, maxBuffered)...)
}

// NewWorker returns a client that reads one topic as part of a consumer group
// and can also produce. Two settings matter for safety:
//   - automatic commits are off, so progress moves only when we say so;
//   - partitions cannot move to another worker in the middle of a batch.
//
// The session timeout sets how long a killed worker's partitions sit idle
// before a replacement gets them. The default of 45 seconds is a long stall;
// much below 10 would mistake a short pause for a death.
func NewWorker(brokers []string, group, topic string) (*kgo.Client, error) {
	return kgo.NewClient(append(producerOpts(brokers, 10_000),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.SessionTimeout(10*time.Second),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)...)
}

func producerOpts(brokers []string, maxBuffered int) []kgo.Opt {
	return []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Wait up to 5 ms so that many payments share one network write.
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.RecordDeliveryTimeout(10 * time.Second),
		kgo.MaxBufferedRecords(maxBuffered),
	}
}

// CreateTopics creates any missing topic. Existing topics are left alone.
func CreateTopics(ctx context.Context, brokers []string, partitions int32, copies int16) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()

	// With 3 copies, 2 must confirm. With 1 local broker, only 1 can.
	minInSync := "1"
	if copies >= 3 {
		minInSync = "2"
	}
	retention := "604800000" // 7 days
	results, err := kadm.NewClient(client).CreateTopics(ctx, partitions, copies,
		map[string]*string{"min.insync.replicas": &minInSync, "retention.ms": &retention},
		TransactionsTopic, DecisionsTopic, QuarantineTopic)
	if err != nil {
		return err
	}
	for _, r := range results {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create %s: %w", r.Topic, r.Err)
		}
	}
	return nil
}
