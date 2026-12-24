// send posts synthetic payments at a steady rate and records what happened to
// each one, for the checker. It is a small tool for correctness tests, not the
// phase 2 load generator.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JashRashne/PayStorm/internal/checker"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/service"
)

func main() { service.Main("send", run) }

type sender struct {
	url      string
	client   *http.Client
	attempts atomic.Int64
	retries  atomic.Int64
}

func run(ctx context.Context, log *slog.Logger) error {
	runID := flag.String("run", "", "run ID; required, and must be new")
	count := flag.Int("count", 1000, "how many payments to send")
	rate := flag.Int("rate", 100, "payments to start per second")
	dir := flag.String("dir", "/data/runs", "where to write the record")
	flag.Parse()
	if !payment.ValidRunID(*runID) || *count < 1 || *rate < 1 {
		return fmt.Errorf("need a valid -run, and -count and -rate above 0")
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	// O_EXCL: never overwrite the record of an earlier run.
	file, err := os.OpenFile(filepath.Join(*dir, *runID+".jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()

	s := &sender{
		url:    service.Env("API_URL", "http://localhost:8080") + "/transactions",
		client: &http.Client{Timeout: 7 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 64}},
	}
	// Keep retrying for up to 90 seconds after the last payment should start.
	planned := time.Duration(*count) * time.Second / time.Duration(*rate)
	ctx, cancel := context.WithTimeout(ctx, planned+90*time.Second)
	defer cancel()

	lines := make([]checker.Line, *count)
	jobs := make(chan int)
	var workers sync.WaitGroup
	for range 64 {
		workers.Go(func() {
			for i := range jobs {
				lines[i] = s.pay(ctx, *runID, i)
			}
		})
	}
	tick := time.NewTicker(time.Second / time.Duration(*rate))
	defer tick.Stop()
	for i := range *count {
		<-tick.C
		jobs <- i
	}
	close(jobs)
	workers.Wait()

	out, confirmed := bufio.NewWriter(file), 0
	enc := json.NewEncoder(out)
	for _, l := range lines {
		if l.Confirmed {
			confirmed++
		}
		_ = enc.Encode(l) // bufio keeps the first error for Flush
	}
	_ = enc.Encode(checker.Line{Finished: true, Started: *count})
	if err := out.Flush(); err != nil {
		return err
	}
	log.Info("Finished sending", "event_type", "send.finished", "run_id", *runID, "unique_payments", *count,
		"confirmed", confirmed, "attempts", s.attempts.Load(), "retries", s.retries.Load())
	return file.Close()
}

// pay sends one payment until it is confirmed or time runs out. Every retry
// uses the same ID, which is what makes it safe.
func (s *sender) pay(ctx context.Context, runID string, i int) checker.Line {
	now := time.Now()
	tx := payment.Transaction{
		RunID: runID, TransactionID: payment.NewID(now),
		AccountID: fmt.Sprintf("acc_%d", i%500), MerchantID: fmt.Sprintf("mer_%d", i%40),
		Currency: []string{"INR", "USD", "EUR", "GBP"}[i%4], AmountMinor: int64(100 + i%90_000),
		EventTime: now.UTC().Truncate(time.Microsecond), RuleVersion: 1,
	}
	// Mix in payments that the rules must review or block.
	switch {
	case i%50 == 0:
		tx.AmountMinor = 60_000_000
	case i%50 == 10:
		tx.AmountMinor = 5_000_000
	case i%50 == 20:
		tx.MerchantID = "mer_blocked_1"
	}
	body, _ := json.Marshal(tx)
	line := checker.Line{ID: tx.TransactionID, Hash: tx.Hash()}
	for !s.post(ctx, body) {
		s.retries.Add(1)
		select {
		case <-ctx.Done():
			return line // recorded as sent but never confirmed
		case <-time.After(200 * time.Millisecond):
		}
	}
	line.Confirmed = true
	if i%20 == 0 {
		// Behave like a client that missed the reply and sent it again.
		s.retries.Add(1)
		s.post(ctx, body)
	}
	return line
}

func (s *sender) post(ctx context.Context, body []byte) bool {
	s.attempts.Add(1)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return false
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body) // lets the connection be reused
	return resp.StatusCode == http.StatusAccepted
}
