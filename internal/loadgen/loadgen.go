// Package loadgen sends synthetic payments at a fixed rate and records what
// happened to each one.
//
// The rate does not depend on how fast the replies are. A generator that waits
// for a reply before sending the next payment slows down together with the
// system, and so hides the problem that it should show. Here, every payment has
// a planned start time, and its latency counts from that time. If too many
// payments are still waiting, a start is missed, and it is counted as missed.
package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JashRashne/PayStorm/internal/checker"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	targetRate = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "paystorm_loadgen_target_rate", Help: "New payments per second that the current step asks for.",
	})
	sentTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_loadgen_sent_total", Help: "Unique payments sent, without retries.",
	})
	confirmedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_loadgen_confirmed_total", Help: "Unique payments confirmed with 202.",
	})
	retriesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_loadgen_retries_total", Help: "Payments sent again with the same ID.",
	})
	missedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "paystorm_loadgen_missed_total", Help: "Planned starts skipped because too many payments were waiting.",
	})
	confirmSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "paystorm_loadgen_confirm_duration_seconds",
		Help: "Time from a payment's planned start to its 202, with retries.", Buckets: service.LatencyBuckets,
	})
)

type Config struct {
	URL   string
	RunID string
	Steps []Step
	// MaxWaiting limits how many payments can wait for a reply at once. It is
	// also the largest number of connections.
	MaxWaiting int
	// RepeatEvery sends every nth confirmed payment again, like a client that
	// missed the reply. 0 turns it off.
	RepeatEvery int
	// Drain is how long to keep retrying after the last step ends.
	Drain  time.Duration
	Record *checker.RunWriter
}

// StepResult is what happened in one step.
type StepResult struct {
	Rate    int     `json:"target_per_second"`
	Seconds float64 `json:"seconds"`
	Planned int64   `json:"planned"`
	Missed  int64   `json:"missed"`
	// ConfirmedPerSecond counts replies that arrived during the step, whichever
	// step the payment began in. Counting by start time would make a slow system
	// look fast, because its late replies would still be credited to the step.
	ConfirmedPerSecond float64 `json:"confirmed_per_second"`
	// The times are for payments planned in this step.
	P50ms float64 `json:"p50_ms"`
	P95ms float64 `json:"p95_ms"`
	P99ms float64 `json:"p99_ms"`
	MaxMs float64 `json:"max_ms"`
	// KeptUp means that nothing was missed and at least 99% of the target rate
	// was confirmed on time.
	KeptUp bool `json:"kept_up"`
}

// Result is what happened in the whole run.
type Result struct {
	RunID        string         `json:"run_id"`
	Steps        []StepResult   `json:"steps"`
	Sent         int64          `json:"sent"`
	Confirmed    int64          `json:"confirmed"`
	Missed       int64          `json:"missed"`
	Attempts     int64          `json:"attempts"`
	Retries      int64          `json:"retries"`
	Replies202   int64          `json:"replies_202"` // more than Confirmed if payments were repeated
	Failures     map[string]int `json:"failures"`    // attempts without a 202, by reason
	RequestBytes int            `json:"request_bytes"`
	P50ms        float64        `json:"p50_ms"`
	P99ms        float64        `json:"p99_ms"`
}

type stepStats struct {
	planned, missed, arrived atomic.Int64
	latency                  histogram
}

type job struct {
	number, step int
	planned      time.Time
}

type generator struct {
	Config
	client *http.Client
	stats  []stepStats // one more than the steps, for replies after the last one
	now    atomic.Int32
	all    histogram

	sent, confirmed, attempts, retries, replies202, requestBytes atomic.Int64

	mu       sync.Mutex
	failures map[string]int
}

// Run sends every step and waits for the last replies. If ctx ends early, the
// result covers what was sent until then.
func Run(ctx context.Context, c Config) Result {
	g := &generator{
		Config: c, stats: make([]stepStats, len(c.Steps)+1), failures: map[string]int{},
		client: &http.Client{
			Timeout: 7 * time.Second, // longer than the API waits for Kafka
			Transport: &http.Transport{
				MaxIdleConnsPerHost: c.MaxWaiting, IdleConnTimeout: time.Minute, DisableCompression: true,
			},
		},
	}
	defer g.client.CloseIdleConnections()

	var length time.Duration
	for _, s := range c.Steps {
		length += s.For
	}
	sendCtx, cancel := context.WithTimeout(ctx, length+c.Drain)
	defer cancel()

	jobs := make(chan job, c.MaxWaiting)
	var workers sync.WaitGroup
	for range c.MaxWaiting {
		workers.Go(func() {
			for j := range jobs {
				g.pay(sendCtx, j)
			}
		})
	}
	g.plan(ctx, jobs)
	close(jobs)
	workers.Wait()
	return g.result()
}

// plan hands out payments at their planned times and never waits for a worker.
func (g *generator) plan(ctx context.Context, jobs chan<- job) {
	defer targetRate.Set(0)
	number, start := 0, time.Now()
	for n, step := range g.Steps {
		g.now.Store(int32(n))
		targetRate.Set(float64(step.Rate))
		stats := &g.stats[n]
		for i := range step.payments() {
			at := start.Add(time.Duration(i) * time.Second / time.Duration(step.Rate))
			// Sleeping is not exact, so payments leave in small groups at high
			// rates. Their planned times stay evenly spread.
			if wait := time.Until(at); wait > 0 && !sleep(ctx, max(wait, time.Millisecond)) {
				return
			}
			stats.planned.Add(1)
			select {
			case jobs <- job{number, n, at}:
				number++
			default:
				stats.missed.Add(1)
				missedTotal.Inc()
			}
		}
		start = start.Add(step.For)
		if !sleep(ctx, time.Until(start)) {
			return
		}
	}
	g.now.Store(int32(len(g.Steps)))
}

// pay sends one payment until it is confirmed or time runs out. Every retry
// uses the same ID, which is what makes it safe.
func (g *generator) pay(ctx context.Context, j job) {
	tx := newPayment(g.RunID, j.number, time.Now())
	body, _ := json.Marshal(tx) // cannot fail: only strings, numbers, and a valid time
	g.requestBytes.Add(int64(len(body)))
	g.sent.Add(1)
	sentTotal.Inc()

	wait := 100 * time.Millisecond
	for !g.post(ctx, body) {
		// Growing, uneven waits stop retries from arriving together and keeping
		// an overloaded system overloaded.
		if !sleep(ctx, wait/2+rand.N(wait)) {
			g.Record.Add(tx.TransactionID, tx.Hash(), false)
			return
		}
		wait = min(2*wait, 2*time.Second)
		g.retries.Add(1)
		retriesTotal.Inc()
	}
	took := time.Since(j.planned)
	g.Record.Add(tx.TransactionID, tx.Hash(), true)
	g.stats[j.step].latency.add(took)
	g.all.add(took)
	g.stats[g.now.Load()].arrived.Add(1)
	g.confirmed.Add(1)
	confirmedTotal.Inc()
	confirmSeconds.Observe(took.Seconds())

	if g.RepeatEvery > 0 && j.number%g.RepeatEvery == 0 {
		g.retries.Add(1)
		retriesTotal.Inc()
		g.post(ctx, body)
	}
}

func (g *generator) post(ctx context.Context, body []byte) bool {
	g.attempts.Add(1)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.URL, bytes.NewReader(body))
	if err != nil {
		g.failed("bad_request")
		return false
	}
	resp, err := g.client.Do(req)
	if err != nil {
		g.failed("no_reply")
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body) // lets the connection be reused
	if resp.StatusCode != http.StatusAccepted {
		g.failed(fmt.Sprintf("http_%d", resp.StatusCode))
		return false
	}
	g.replies202.Add(1)
	return true
}

func (g *generator) failed(reason string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.failures[reason]++
}

func (g *generator) result() Result {
	r := Result{
		RunID: g.RunID, Sent: g.sent.Load(), Confirmed: g.confirmed.Load(), Attempts: g.attempts.Load(),
		Retries: g.retries.Load(), Replies202: g.replies202.Load(), Failures: g.failures,
		P50ms: ms(g.all.percentile(.5)), P99ms: ms(g.all.percentile(.99)),
	}
	if r.Sent > 0 {
		r.RequestBytes = int(g.requestBytes.Load() / r.Sent)
	}
	for i, step := range g.Steps {
		s := &g.stats[i]
		rate := float64(s.arrived.Load()) / step.For.Seconds()
		r.Missed += s.missed.Load()
		r.Steps = append(r.Steps, StepResult{
			Rate: step.Rate, Seconds: step.For.Seconds(), Planned: s.planned.Load(), Missed: s.missed.Load(),
			ConfirmedPerSecond: rate,
			P50ms:              ms(s.latency.percentile(.5)), P95ms: ms(s.latency.percentile(.95)),
			P99ms: ms(s.latency.percentile(.99)), MaxMs: ms(s.latency.percentile(1)),
			KeptUp: s.missed.Load() == 0 && rate >= .99*float64(step.Rate),
		})
	}
	return r
}

// newPayment makes a payment. Its accounts are spread evenly, because the
// account picks the Kafka partition, and one busy partition would be a limit.
func newPayment(runID string, i int, now time.Time) payment.Transaction {
	tx := payment.Transaction{
		RunID: runID, TransactionID: payment.NewID(now),
		AccountID: fmt.Sprintf("acc_%d", i%100_000), MerchantID: fmt.Sprintf("mer_%d", i%1000),
		Currency: []string{"INR", "USD", "EUR", "GBP"}[i%4], AmountMinor: int64(100 + i%90_000),
		EventTime: now.UTC().Truncate(time.Microsecond), RuleVersion: 1,
	}
	// Mix in payments that the rules must review or block.
	switch i % 50 {
	case 0:
		tx.AmountMinor = 60_000_000
	case 10:
		tx.AmountMinor = 5_000_000
	case 20:
		tx.MerchantID = "mer_blocked_1"
	}
	return tx
}

// sleep waits, and reports whether ctx is still going.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
