package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/storage"
)

// Database answers questions about payments that reached PostgreSQL. The Find
// methods return nil when there is no such payment.
type Database interface {
	FindPayment(ctx context.Context, runID, transactionID string) (*storage.SavedPayment, error)
	FindQuarantined(ctx context.Context, runID, transactionID string) (*storage.Quarantined, error)
	DecisionTotals(ctx context.Context, runID string) ([]storage.DecisionTotal, error)
	MerchantTotals(ctx context.Context, runID string, from, to time.Time, limit int) ([]storage.MerchantTotal, error)
}

// ReceiptReader returns the message at one place in the transactions topic, or
// nil if there is none.
type ReceiptReader interface {
	ReadTransaction(ctx context.Context, partition int32, offset int64) ([]byte, error)
}

const (
	StatusSaved          = "saved"
	StatusProcessing     = "processing"
	StatusNeedsAttention = "needs_attention"
	StatusNotFound       = "not_found"
)

type LookupReply struct {
	Status  string                `json:"status"`
	Message string                `json:"message"`
	Reason  string                `json:"reason,omitempty"`
	Payment *storage.SavedPayment `json:"payment,omitempty"`
}

const lookupTimeout = 3 * time.Second

// lookup handles GET /transactions/{id}?run_id=...&partition=...&offset=...
// The partition and offset come from the 202 receipt and are optional.
func (s *server) lookup(w http.ResponseWriter, r *http.Request) {
	id, runID := strings.ToLower(r.PathValue("id")), r.URL.Query().Get("run_id")
	if !payment.ValidIDs(runID, id) {
		s.fail(w, http.StatusBadRequest, "invalid_lookup", "need a UUID in the path and a valid run_id")
		return
	}
	receipt, err := parseReceipt(r)
	if err != nil {
		s.fail(w, http.StatusBadRequest, "invalid_lookup", "partition and offset must both be whole numbers from the receipt")
		return
	}

	// Lookups are extra work, so only a few run at once. They must never slow
	// down accepting payments.
	select {
	case s.lookups <- struct{}{}:
		defer func() { <-s.lookups }()
	default:
		w.Header().Set("Retry-After", "1")
		s.fail(w, http.StatusServiceUnavailable, "overloaded", "too many lookups; try again")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), lookupTimeout)
	defer cancel()

	answer, err := s.find(ctx, runID, id, receipt)
	if err != nil {
		// Never turn "I could not check" into "not found".
		s.log.Error("Lookup failed", "event_type", "api.lookup.failed", "run_id", runID, "transaction_id", id, "error", err.Error())
		s.fail(w, http.StatusServiceUnavailable, "lookup_unavailable", "could not check this payment now; try again")
		return
	}
	status := http.StatusOK
	if answer.Status == StatusNotFound {
		status = http.StatusNotFound
	}
	reply(w, status, answer)
}

// find asks the most certain source first: saved, then quarantined, then Kafka.
func (s *server) find(ctx context.Context, runID, id string, receipt *Receipt) (LookupReply, error) {
	saved, err := s.db.FindPayment(ctx, runID, id)
	if err != nil {
		return LookupReply{}, err
	}
	if saved != nil {
		return LookupReply{Status: StatusSaved, Message: "saved", Payment: saved}, nil
	}
	bad, err := s.db.FindQuarantined(ctx, runID, id)
	if err != nil {
		return LookupReply{}, err
	}
	if bad != nil {
		return LookupReply{Status: StatusNeedsAttention, Message: "accepted, needs attention", Reason: bad.Reason}, nil
	}
	if receipt != nil {
		message, err := s.receipts.ReadTransaction(ctx, receipt.Partition, receipt.Offset)
		if err != nil {
			return LookupReply{}, err
		}
		// Check the content: a receipt for someone else's payment proves nothing.
		if gotRun, gotID, ok := payment.IDsIn(message); ok && gotRun == runID && gotID == id {
			return LookupReply{Status: StatusProcessing, Message: "accepted, processing"}, nil
		}
	}
	return LookupReply{Status: StatusNotFound, Message: "not found or not saved yet"}, nil
}

// parseReceipt returns nil if the request has no receipt.
func parseReceipt(r *http.Request) (*Receipt, error) {
	q := r.URL.Query()
	if !q.Has("partition") && !q.Has("offset") {
		return nil, nil
	}
	partition, err := strconv.ParseUint(q.Get("partition"), 10, 31)
	if err != nil {
		return nil, err
	}
	offset, err := strconv.ParseUint(q.Get("offset"), 10, 63)
	if err != nil {
		return nil, err
	}
	return &Receipt{Partition: int32(partition), Offset: int64(offset)}, nil
}
