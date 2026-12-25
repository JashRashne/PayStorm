package loadgen

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JashRashne/PayStorm/internal/checker"
	"github.com/JashRashne/PayStorm/internal/payment"
)

// start runs the generator against a fake API and reads its record back.
func start(t *testing.T, c Config, api http.HandlerFunc) (r Result, started, confirmed map[string]string) {
	t.Helper()
	srv := httptest.NewServer(api)
	defer srv.Close()
	var record bytes.Buffer
	c.URL, c.RunID, c.Record = srv.URL, "test", checker.NewRunWriter(&record)
	r = Run(context.Background(), c)
	if err := c.Record.Finish(); err != nil {
		t.Fatal(err)
	}
	started, confirmed, err := checker.ReadRun(&record)
	if err != nil {
		t.Fatal(err)
	}
	return r, started, confirmed
}

func accept(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }

func TestEveryPaymentIsValidAndRecorded(t *testing.T) {
	var mu sync.Mutex
	got := map[string]string{}
	r, started, confirmed := start(t, Config{Steps: []Step{{200, time.Second}, {400, time.Second}}, MaxWaiting: 50},
		func(w http.ResponseWriter, req *http.Request) {
			body, _ := io.ReadAll(req.Body)
			tx, err := payment.ParseRequest(body)
			if err != nil {
				t.Errorf("the API would refuse this payment: %v", err)
			}
			mu.Lock()
			got[tx.TransactionID] = tx.Hash()
			mu.Unlock()
			accept(w, req)
		})
	if r.Sent != 600 || r.Confirmed != 600 || r.Steps[0].Planned != 200 || r.Steps[1].Planned != 400 {
		t.Errorf("wrong counts: %+v", r)
	}
	if len(got) != 600 || len(started) != 600 || len(confirmed) != 600 {
		t.Errorf("API saw %d, record has %d started and %d confirmed", len(got), len(started), len(confirmed))
	}
	for id, hash := range got {
		if confirmed[id] != hash {
			t.Fatalf("payment %s was recorded with other content", id)
		}
	}
}

func TestRetriesKeepTheIDAndAreNotNewPayments(t *testing.T) {
	var mu sync.Mutex
	tries := map[string]int{}
	r, _, confirmed := start(t, Config{Steps: []Step{{100, time.Second}}, MaxWaiting: 100, Drain: 10 * time.Second},
		func(w http.ResponseWriter, req *http.Request) {
			body, _ := io.ReadAll(req.Body)
			tx, _ := payment.ParseRequest(body)
			mu.Lock()
			tries[tx.TransactionID]++
			first := tries[tx.TransactionID] == 1
			mu.Unlock()
			if first {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			accept(w, req)
		})
	if len(tries) != 100 || len(confirmed) != 100 || r.Confirmed != 100 {
		t.Errorf("%d IDs seen, %d confirmed", len(tries), r.Confirmed)
	}
	if r.Attempts != 200 || r.Retries != 100 || r.Failures["http_503"] != 100 {
		t.Errorf("wrong counts: %+v", r)
	}
}

func TestUnconfirmedPaymentsAreRecordedAsSuch(t *testing.T) {
	r, started, confirmed := start(t, Config{Steps: []Step{{50, time.Second}}, MaxWaiting: 50},
		func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	if len(started) != 50 || len(confirmed) != 0 || r.Confirmed != 0 || r.Steps[0].KeptUp {
		t.Errorf("%d started, %d confirmed, %+v", len(started), len(confirmed), r)
	}
}

// A slow system must show up as missed starts and long times. It must not
// quietly lower the rate.
func TestSlowRepliesDoNotSlowThePlan(t *testing.T) {
	var most, waiting atomic.Int64
	r, _, _ := start(t, Config{Steps: []Step{{200, time.Second}}, MaxWaiting: 10, Drain: 10 * time.Second},
		func(w http.ResponseWriter, req *http.Request) {
			most.Store(max(most.Load(), waiting.Add(1)))
			defer waiting.Add(-1)
			time.Sleep(200 * time.Millisecond)
			accept(w, req)
		})
	s := r.Steps[0]
	if s.Planned != 200 || s.Missed == 0 || s.Planned != r.Sent+r.Missed || s.KeptUp {
		t.Errorf("the slow system was not reported: %+v", r)
	}
	if most.Load() > 10 {
		t.Errorf("%d payments waited at once, more than allowed", most.Load())
	}
	// A payment that queued behind another took two turns of 200 ms.
	if s.P99ms < 350 {
		t.Errorf("p99 is %.0f ms, so time spent queueing is missing", s.P99ms)
	}
}

func TestPercentilesAreClose(t *testing.T) {
	var h histogram
	var exact []time.Duration
	for i := range 20_000 {
		d := time.Duration(i*i/40) * time.Microsecond // 0 to 10 seconds
		h.add(d)
		exact = append(exact, d)
	}
	slices.Sort(exact)
	for _, p := range []float64{.01, .5, .95, .99, 1} {
		want := exact[int(p*float64(len(exact)))-1]
		got := h.percentile(p)
		if got < want || float64(got) > float64(want)*1.016+float64(time.Microsecond) {
			t.Errorf("p%g: got %v, want %v", p*100, got, want)
		}
	}
	if (&histogram{}).percentile(.99) != 0 {
		t.Error("an empty histogram should answer 0")
	}
}

func TestParseSteps(t *testing.T) {
	got, err := ParseSteps("500:30s, 1000:1m")
	if err != nil || !slices.Equal(got, []Step{{500, 30 * time.Second}, {1000, time.Minute}}) {
		t.Errorf("got %v, %v", got, err)
	}
	for _, bad := range []string{"", "500", "0:10s", "x:10s", "500:10", "500:1ms", "500:10s,"} {
		if _, err := ParseSteps(bad); err == nil {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestCompare(t *testing.T) {
	lost := map[string]int{"no_reply": 2}
	for name, c := range map[string]struct {
		api      int64
		failures map[string]int
		want     bool
	}{
		"equal":                            {100, nil, true},
		"API counted fewer":                {99, lost, false},
		"API counted more for no reason":   {101, nil, false},
		"replies lost on the way":          {102, lost, true},
		"more missing than can be excused": {103, lost, false},
	} {
		if got := Compare(50, 50+c.api, Result{Replies202: 100, Failures: c.failures}); got.Agrees != c.want {
			t.Errorf("%s: %+v", name, got)
		}
	}
}
