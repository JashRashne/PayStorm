package kafka

import (
	"errors"
	"log/slog"
	"strconv"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Headers on a quarantine message. Together the first three say exactly where
// the original is, so a message quarantined twice after a crash can be spotted.
const (
	HeaderTopic     = "source_topic"
	HeaderPartition = "source_partition"
	HeaderOffset    = "source_offset"
	HeaderService   = "service"
	HeaderReason    = "reason"
)

// QuarantineRecord wraps a message that can never be processed. The original
// bytes stay unchanged, so it can be inspected, fixed, and sent again.
func QuarantineRecord(service string, src *kgo.Record, reason error) *kgo.Record {
	return &kgo.Record{
		Topic: QuarantineTopic,
		Key:   src.Key,
		Value: src.Value,
		Headers: []kgo.RecordHeader{
			{Key: HeaderTopic, Value: []byte(src.Topic)},
			{Key: HeaderPartition, Value: []byte(strconv.Itoa(int(src.Partition)))},
			{Key: HeaderOffset, Value: []byte(strconv.FormatInt(src.Offset, 10))},
			{Key: HeaderService, Value: []byte(service)},
			{Key: HeaderReason, Value: []byte(reason.Error())},
		},
	}
}

// Origin reads back where a quarantined message came from.
func Origin(rec *kgo.Record) (topic string, partition int32, offset int64, service, reason string, err error) {
	h := make(map[string]string, len(rec.Headers))
	for _, header := range rec.Headers {
		h[header.Key] = string(header.Value)
	}
	p, err1 := strconv.ParseInt(h[HeaderPartition], 10, 32)
	offset, err2 := strconv.ParseInt(h[HeaderOffset], 10, 64)
	return h[HeaderTopic], int32(p), offset, h[HeaderService], h[HeaderReason], errors.Join(err1, err2)
}

func LogQuarantined(log *slog.Logger, src *kgo.Record, reason error) {
	log.Error("Sending a message to quarantine", "event_type", "message.quarantined",
		"source_topic", src.Topic, "partition", src.Partition, "offset", src.Offset, "error", reason.Error())
}
