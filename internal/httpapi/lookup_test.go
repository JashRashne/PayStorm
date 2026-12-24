package httpapi

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/JashRashne/PayStorm/internal/storage"
)

type fakeDB struct {
	saved       *storage.SavedPayment
	quarantined *storage.Quarantined
	err         error
}

func (f fakeDB) FindPayment(context.Context, string, string) (*storage.SavedPayment, error) {
	return f.saved, f.err
}
func (f fakeDB) FindQuarantined(context.Context, string, string) (*storage.Quarantined, error) {
	return f.quarantined, f.err
}

func (f fakeDB) DecisionTotals(context.Context, string) ([]storage.DecisionTotal, error) {
	return []storage.DecisionTotal{{Decision: "ALLOW", Payments: 3}}, f.err
}
func (f fakeDB) MerchantTotals(_ context.Context, _ string, _, _ time.Time, limit int) ([]storage.MerchantTotal, error) {
	return []storage.MerchantTotal{{Payments: int64(limit)}}, f.err
}

func TestReports(t *testing.T) {
	const window = "&from=2026-12-24T00:00:00Z&to=2026-12-25T00:00:00Z"
	for path, want := range map[string]int{
		"/reports/decisions?run_id=r1":                                                   200,
		"/reports/decisions":                                                             400,
		"/reports/merchants?run_id=r1" + window:                                          200,
		"/reports/merchants?run_id=r1" + window + "&limit=100":                           200,
		"/reports/merchants?run_id=r1" + window + "&limit=101":                           400,
		"/reports/merchants?run_id=r1":                                                   400,
		"/reports/merchants?run_id=r1&from=2026-12-25T00:00:00Z&to=2026-12-24T00:00:00Z": 400,
		"/reports/merchants?run_id=r1&from=2026-01-01T00:00:00Z&to=2026-12-24T00:00:00Z": 400,
	} {
		h := New(Config{DB: fakeDB{}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != want {
			t.Errorf("%s: got %d %s", path, w.Code, w.Body)
		}
	}
}

type fakeTopic struct {
	message string
	err     error
}

func (f fakeTopic) ReadTransaction(context.Context, int32, int64) ([]byte, error) {
	return []byte(f.message), f.err
}

func TestLookup(t *testing.T) {
	const path = "/transactions/019B4F00-0000-7000-8000-000000000001?run_id=r1"
	const receipt = path + "&partition=3&offset=42"
	other := strings.Replace(good, "000000000001", "000000000002", 1)
	otherRun := strings.Replace(good, `"r1"`, `"r2"`, 1)

	for _, tc := range []struct {
		name, path string
		db         fakeDB
		topic      fakeTopic
		code       int
		body       string
	}{
		{"saved", path, fakeDB{saved: &storage.SavedPayment{Decision: "ALLOW"}}, fakeTopic{}, 200, `"saved"`},
		{"quarantined", receipt, fakeDB{quarantined: &storage.Quarantined{Reason: "bad"}}, fakeTopic{message: good}, 200, `"needs_attention"`},
		{"not saved, right receipt", receipt, fakeDB{}, fakeTopic{message: good}, 200, `"accepted, processing"`},
		{"receipt of another payment", receipt, fakeDB{}, fakeTopic{message: other}, 404, `"not_found"`},
		{"receipt of another run", receipt, fakeDB{}, fakeTopic{message: otherRun}, 404, `"not_found"`},
		{"receipt points at nothing", receipt, fakeDB{}, fakeTopic{}, 404, `"not_found"`},
		{"no receipt", path, fakeDB{}, fakeTopic{message: good}, 404, `"not_found"`},
		{"database down", receipt, fakeDB{err: errors.New("down")}, fakeTopic{message: good}, 503, `"lookup_unavailable"`},
		{"Kafka down", receipt, fakeDB{}, fakeTopic{err: errors.New("down")}, 503, `"lookup_unavailable"`},
		{"half a receipt", path + "&partition=3", fakeDB{}, fakeTopic{}, 400, `"invalid_lookup"`},
		{"negative offset", path + "&partition=3&offset=-1", fakeDB{}, fakeTopic{}, 400, `"invalid_lookup"`},
		{"no run", "/transactions/019b4f00-0000-7000-8000-000000000001", fakeDB{}, fakeTopic{}, 400, `"invalid_lookup"`},
		{"bad ID", "/transactions/7?run_id=r1", fakeDB{}, fakeTopic{}, 400, `"invalid_lookup"`},
	} {
		h := New(Config{DB: tc.db, Receipts: tc.topic, MaxPending: 1, Timeout: time.Second,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) {
			t.Errorf("%s: got %d %s", tc.name, w.Code, w.Body)
		}
	}
}
