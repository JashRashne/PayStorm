// checker proves, or disproves, that one run is complete and correct.
//
// It prints PASS, FAIL, or INCONCLUSIVE, and exits with 0, 1, or 2.
// INCONCLUSIVE means that it could not look properly. That is never a pass.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/JashRashne/PayStorm/internal/checker"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/screening"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	runID := flag.String("run", "", "run ID to check")
	dir := flag.String("dir", "/data/runs", "where the sender's record is")
	wait := flag.Duration("wait", 90*time.Second, "how long to wait for the workers to catch up")
	flag.Parse()

	in, err := collect(*runID, *dir, *wait)
	if err != nil {
		fmt.Println("INCONCLUSIVE:", err)
		os.Exit(2)
	}
	fmt.Printf("run %s\n", *runID)
	fmt.Printf("  sent             %6d unique payments\n", len(in.Started))
	fmt.Printf("  confirmed (202)  %6d\n", len(in.Confirmed))
	fmt.Printf("  Kafka accepted   %6d unique, %d messages\n", len(in.Transactions.ByID), in.Transactions.Messages)
	fmt.Printf("  Kafka decisions  %6d unique, %d messages\n", len(in.Decisions.ByID), in.Decisions.Messages)
	fmt.Printf("  PostgreSQL       %6d rows\n", in.Saved.Messages)
	fmt.Printf("  quarantined      %6d\n", in.Quarantined)

	switch verdict, problems := checker.Judge(in); verdict {
	case checker.Pass:
		fmt.Println("PASS: every confirmed payment was saved once, with the right content and decision")
	case checker.Fail:
		fmt.Println("FAIL")
		for _, p := range problems {
			fmt.Println("  -", p)
		}
		os.Exit(1)
	default:
		fmt.Println("INCONCLUSIVE: no payment was confirmed, so there is nothing to prove")
		os.Exit(2)
	}
}

func collect(runID, dir string, wait time.Duration) (checker.Input, error) {
	var in checker.Input
	if !payment.ValidRunID(runID) {
		return in, errors.New("need a valid -run")
	}
	file, err := os.Open(filepath.Join(dir, runID+".jsonl"))
	if err != nil {
		return in, err
	}
	defer file.Close()
	if in.Started, in.Confirmed, err = checker.ReadRun(file); err != nil {
		return in, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if err := kafka.WaitUntilRead(ctx, service.Brokers(), kafka.ScreenerGroup, kafka.WriterGroup, kafka.QuarantineGroup); err != nil {
		return in, fmt.Errorf("the workers have not caught up: %w", err)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var first time.Time
	in.Transactions = checker.NewFacts()
	err = eachOf(ctx, kafka.TransactionsTopic, runID, func(rec *kgo.Record) error {
		a, err := payment.DecodeAccepted(rec.Value)
		if err != nil {
			return nil // unreadable, so it must be in quarantine, which is counted below
		}
		// Work the decision out again, so that a wrong one cannot hide.
		outcome, reasons, err := screening.Screen(a.Transaction)
		if err != nil {
			return nil
		}
		if first.IsZero() || rec.Timestamp.Before(first) {
			first = rec.Timestamp
		}
		in.Transactions.Add(a.TransactionID, checker.Fact{Hash: a.Hash(), Decision: decision(string(outcome), reasons)})
		return nil
	})
	if err != nil {
		return in, err
	}

	in.Decisions = checker.NewFacts()
	err = eachOf(ctx, kafka.DecisionsTopic, runID, func(rec *kgo.Record) error {
		if d, err := payment.DecodeDecision(rec.Value); err == nil {
			in.Decisions.Add(d.TransactionID, checker.Fact{Hash: d.Hash(), Decision: decision(string(d.Outcome), d.Reasons)})
		}
		return nil
	})
	if err != nil {
		return in, err
	}

	// A quarantined message counts against this run if it names the run, or if
	// it is too broken to name any run and arrived after this one began. If
	// nothing from this run is in Kafka, there is no start time to compare with,
	// and older messages must not be blamed on it. Such a run can never pass.
	err = kafka.ReadAll(ctx, service.Brokers(), kafka.QuarantineTopic, func(batch []*kgo.Record) error {
		for _, rec := range batch {
			run, _, ok := payment.IDsIn(rec.Value)
			if run == runID || !ok && !first.IsZero() && !rec.Timestamp.Before(first) {
				in.Quarantined++
			}
		}
		return nil
	})
	if err != nil {
		return in, err
	}

	db, err := storage.OpenReader(ctx, service.DatabaseURL(), 1)
	if err != nil {
		return in, err
	}
	defer db.Close()
	in.Saved = checker.NewFacts()
	in.Conflicts, err = db.EachPayment(ctx, runID, func(tx payment.Transaction, savedHash, outcome string, reasons []string) {
		hash := tx.Hash() // from the columns themselves
		if hash != savedHash {
			hash = "row does not match its own hash"
		}
		in.Saved.Add(tx.TransactionID, checker.Fact{Hash: hash, Decision: decision(outcome, reasons)})
	})
	return in, err
}

func decision(outcome string, reasons []string) string {
	return outcome + ":" + strings.Join(reasons, ",")
}

func eachOf(ctx context.Context, topic, runID string, handle func(*kgo.Record) error) error {
	return kafka.ReadAll(ctx, service.Brokers(), topic, func(batch []*kgo.Record) error {
		for _, rec := range batch {
			if run, _, ok := payment.IDsIn(rec.Value); !ok || run != runID {
				continue
			}
			if err := handle(rec); err != nil {
				return err
			}
		}
		return nil
	})
}
