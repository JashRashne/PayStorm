package payment

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

const good = `{"run_id":"r1","transaction_id":"019B4F00-0000-7000-8000-000000000001","account_id":"acc_1","merchant_id":"mer_1","currency":"INR","amount_minor":12550,"event_time":"2026-12-24T19:30:00.1234567+05:30","rule_version":1}`

func TestParseRequestNormalizes(t *testing.T) {
	got, err := ParseRequest([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	if got.TransactionID != "019b4f00-0000-7000-8000-000000000001" {
		t.Errorf("ID not lowercased: %s", got.TransactionID)
	}
	if want := time.Date(2026, 12, 24, 14, 0, 0, 123456000, time.UTC); !got.EventTime.Equal(want) {
		t.Errorf("event time = %s, want %s", got.EventTime, want)
	}
}

func TestParseRequestRejects(t *testing.T) {
	for name, change := range map[string][2]string{
		"decimal amount":  {`12550`, `125.50`},
		"zero amount":     {`12550`, `0`},
		"negative amount": {`12550`, `-1`},
		"bad UUID":        {`019B4F00-`, `019B4F00+`},
		"bad currency":    {`INR`, `inr`},
		"hash separator":  {`acc_1`, `acc|1`},
		"unknown field":   {`"run_id"`, `"extra":1,"run_id"`},
		"missing time":    {`"event_time":"2026-12-24T19:30:00.1234567+05:30",`, ``},
		"no rule version": {`"rule_version":1`, `"rule_version":0`},
		"second object":   {`"rule_version":1}`, `"rule_version":1}{}`},
	} {
		body := strings.Replace(good, change[0], change[1], 1)
		if body == good {
			t.Fatalf("%s: test did not change the body", name)
		}
		if _, err := ParseRequest([]byte(body)); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

func TestHashSurvivesKafkaAndSeesChanges(t *testing.T) {
	tx, err := ParseRequest([]byte(good))
	if err != nil {
		t.Fatal(err)
	}
	d := Decision{Accepted: Accepted{Transaction: tx, AcceptedAt: time.Now()}, PayloadHash: tx.Hash(), Outcome: Allow}
	b, _ := json.Marshal(d)
	if _, err := DecodeDecision(b); err != nil {
		t.Fatalf("round trip: %v", err)
	}
	d.AmountMinor++
	b, _ = json.Marshal(d)
	if _, err := DecodeDecision(b); err == nil {
		t.Error("changed amount was not noticed")
	}
}
