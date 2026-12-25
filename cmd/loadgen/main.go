// loadgen is PayStorm's only load tool. It sends synthetic payments at a fixed
// rate, in one or more steps, and records every ID for the checker.
//
// It writes two files: <run>.run, for the checker, and <run>.json, with the
// measurements and the settings they were made with.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/JashRashne/PayStorm/internal/checker"
	"github.com/JashRashne/PayStorm/internal/health"
	"github.com/JashRashne/PayStorm/internal/loadgen"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/service"
)

func main() { service.Main("loadgen", run) }

type report struct {
	Revision   string    `json:"code_revision"`
	StartedAt  time.Time `json:"started_at"`
	MaxWaiting int       `json:"max_waiting"`
	loadgen.Result
	Comparison *loadgen.Comparison `json:"comparison,omitempty"`
}

func run(ctx context.Context, log *slog.Logger) error {
	runID := flag.String("run", "", "run ID; required, and must be new")
	stepsText := flag.String("steps", "100:10s", "rates and times, such as 500:30s,1000:30s")
	waiting := flag.Int("max-waiting", 1000, "most payments that may wait for a reply at once")
	repeat := flag.Int("repeat-every", 0, "send every nth confirmed payment again; 0 is off")
	drain := flag.Duration("drain", 30*time.Second, "how long to keep retrying after the last step")
	dir := flag.String("dir", "/data/runs", "where to write the record")
	flag.Parse()
	steps, err := loadgen.ParseSteps(*stepsText)
	if err != nil {
		return err
	}
	if !payment.ValidRunID(*runID) || *waiting < 1 || *repeat < 0 {
		return errors.New("need a valid -run, -max-waiting above 0, and -repeat-every of 0 or more")
	}
	if err := os.MkdirAll(*dir, 0o755); err != nil {
		return err
	}
	// O_EXCL: never overwrite the record of an earlier run.
	file, err := os.OpenFile(filepath.Join(*dir, *runID+".run"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()
	stopHealth, err := health.Serve(service.HealthAddr(), log, nil)
	if err != nil {
		return err
	}
	defer stopHealth()

	// Without PROMETHEUS_URL there is no comparison. The crash test leaves it
	// out, because restarting the API sets its counters back to 0.
	prom := loadgen.Prometheus{URL: service.Env("PROMETHEUS_URL", "")}
	var before int64
	if prom.URL != "" {
		if before, err = prom.Confirmed(ctx); err != nil {
			return fmt.Errorf("ask Prometheus: %w", err)
		}
	}

	out := report{Revision: service.Revision, StartedAt: time.Now().UTC(), MaxWaiting: *waiting}
	record := checker.NewRunWriter(file)
	out.Result = loadgen.Run(ctx, loadgen.Config{
		URL: service.Env("API_URL", "http://localhost:8080") + "/transactions", RunID: *runID, Steps: steps,
		MaxWaiting: *waiting, RepeatEvery: *repeat, Drain: *drain, Record: record,
	})
	if err := errors.Join(record.Finish(), file.Close()); err != nil {
		return fmt.Errorf("the record is not usable: %w", err)
	}
	if prom.URL != "" && ctx.Err() == nil {
		if out.Comparison, err = compare(ctx, prom, before, out); err != nil {
			return fmt.Errorf("ask Prometheus: %w", err)
		}
	}
	text, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(*dir, *runID+".json"), append(text, '\n'), 0o644); err != nil {
		return err
	}
	show(out)
	if ctx.Err() != nil {
		return errors.New("stopped before the last step ended")
	}
	if out.Comparison != nil && !out.Comparison.Agrees {
		return errors.New("the API and the generator counted different numbers of payments")
	}
	return nil
}

func compare(ctx context.Context, prom loadgen.Prometheus, before int64, r report) (*loadgen.Comparison, error) {
	// Prometheus looks every 2 seconds, so give it time to see the last replies.
	time.Sleep(5 * time.Second)
	after, err := prom.Confirmed(ctx)
	if err != nil {
		return nil, err
	}
	c := loadgen.Compare(before, after, r.Result)
	since := time.Since(r.StartedAt)
	if c.APIP50ms, err = prom.Percentile(ctx, .5, since); err != nil {
		return nil, err
	}
	c.APIP99ms, err = prom.Percentile(ctx, .99, since)
	return &c, err
}

func show(r report) {
	fmt.Printf("\nrun %s\n", r.RunID)
	fmt.Printf("%9s %6s %9s %8s %12s %8s %8s %8s %8s  %s\n",
		"target/s", "secs", "planned", "missed", "confirmed/s", "p50 ms", "p95 ms", "p99 ms", "max ms", "kept up")
	for _, s := range r.Steps {
		kept := "no"
		if s.KeptUp {
			kept = "yes"
		}
		fmt.Printf("%9d %6.0f %9d %8d %12.0f %8.1f %8.1f %8.1f %8.1f  %s\n", s.Rate, s.Seconds, s.Planned, s.Missed,
			s.ConfirmedPerSecond, s.P50ms, s.P95ms, s.P99ms, s.MaxMs, kept)
	}
	fmt.Printf("sent %d unique payments of %d bytes, confirmed %d, missed %d starts\n", r.Sent, r.RequestBytes, r.Confirmed, r.Missed)
	fmt.Printf("attempts %d, retries %d, failures %v\n", r.Attempts, r.Retries, r.Failures)
	if c := r.Comparison; c != nil {
		word := "DIFFERENT"
		if c.Agrees {
			word = "agrees"
		}
		fmt.Printf("202 replies: API %d, generator %d (%s)\n", c.API, c.Generator, word)
		fmt.Printf("p50 / p99:   API %.1f / %.1f ms, generator %.1f / %.1f ms\n", c.APIP50ms, c.APIP99ms, r.P50ms, r.P99ms)
	}
	fmt.Println()
}
