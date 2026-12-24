package main

import (
	"io"
	"log/slog"
	"testing"

	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestBadMessageDoesNotBlockGoodOnes(t *testing.T) {
	good := `{"run_id":"r1","transaction_id":"019b4f00-0000-7000-8000-000000000001","account_id":"acc_1","merchant_id":"mer_1","currency":"INR","amount_minor":100,"event_time":"2026-12-24T14:00:00Z","rule_version":1}`
	out := screen([]*kgo.Record{
		{Topic: kafka.TransactionsTopic, Offset: 1, Value: []byte(good)},
		{Topic: kafka.TransactionsTopic, Partition: 2, Offset: 7, Value: []byte("not json")},
		{Topic: kafka.TransactionsTopic, Offset: 2, Value: []byte(good)},
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	want := []string{kafka.DecisionsTopic, kafka.QuarantineTopic, kafka.DecisionsTopic}
	for i, rec := range out {
		if rec.Topic != want[i] {
			t.Errorf("message %d went to %s, want %s", i, rec.Topic, want[i])
		}
	}
	bad := out[1]
	if string(bad.Value) != "not json" || string(bad.Headers[1].Value) != "2" || string(bad.Headers[2].Value) != "7" {
		t.Errorf("quarantine lost the original content or position: %+v", bad)
	}
}
