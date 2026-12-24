package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
)

const (
	reportTimeout    = 5 * time.Second
	maxReportWindow  = 31 * 24 * time.Hour
	maxReportRows    = 100
	defaultReportTop = 20
)

// decisionReport handles GET /reports/decisions?run_id=...
func (s *server) decisionReport(w http.ResponseWriter, r *http.Request) {
	runID := r.URL.Query().Get("run_id")
	if !payment.ValidRunID(runID) {
		s.fail(w, http.StatusBadRequest, "invalid_report", "need a valid run_id")
		return
	}
	s.report(w, r, func(ctx context.Context) (any, error) { return s.db.DecisionTotals(ctx, runID) })
}

// merchantReport handles GET /reports/merchants?run_id=...&from=...&to=...&limit=...
func (s *server) merchantReport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	runID := q.Get("run_id")
	from, err1 := time.Parse(time.RFC3339, q.Get("from"))
	to, err2 := time.Parse(time.RFC3339, q.Get("to"))
	if !payment.ValidRunID(runID) || err1 != nil || err2 != nil || !from.Before(to) || to.Sub(from) > maxReportWindow {
		s.fail(w, http.StatusBadRequest, "invalid_report", "need a valid run_id, and from and to as RFC 3339 times at most 31 days apart")
		return
	}
	limit := defaultReportTop
	if text := q.Get("limit"); text != "" {
		n, err := strconv.Atoi(text)
		if err != nil || n < 1 || n > maxReportRows {
			s.fail(w, http.StatusBadRequest, "invalid_report", "limit must be between 1 and 100")
			return
		}
		limit = n
	}
	s.report(w, r, func(ctx context.Context) (any, error) { return s.db.MerchantTotals(ctx, runID, from, to, limit) })
}

// report runs one query with a time limit. Reports read many rows, so only two
// run at once and lookups keep their database connections.
func (s *server) report(w http.ResponseWriter, r *http.Request, query func(context.Context) (any, error)) {
	select {
	case s.reports <- struct{}{}:
		defer func() { <-s.reports }()
	default:
		w.Header().Set("Retry-After", "1")
		s.fail(w, http.StatusServiceUnavailable, "overloaded", "too many reports; try again")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), reportTimeout)
	defer cancel()
	rows, err := query(ctx)
	if err != nil {
		s.log.Error("Report failed", "event_type", "api.report.failed", "error", err.Error())
		s.fail(w, http.StatusServiceUnavailable, "report_unavailable", "could not run this report now; try again")
		return
	}
	reply(w, http.StatusOK, map[string]any{"rows": rows})
}
