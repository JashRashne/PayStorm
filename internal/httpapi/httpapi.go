// Package httpapi accepts payments over HTTP.
package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/JashRashne/PayStorm/internal/health"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/payment"
	"github.com/JashRashne/PayStorm/internal/screening"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	// A histogram also counts, so this gives requests per second, errors by
	// status code, and latency.
	requestSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "paystorm_api_request_duration_seconds",
		Help: "Time to answer POST /transactions, by status code.", Buckets: service.LatencyBuckets,
	}, []string{"code"})
	pending = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "paystorm_api_pending", Help: "Payments waiting for Kafka to confirm them.",
	})
)

// Start at 0, not missing, so that the first payments are counted too.
func init() { requestSeconds.WithLabelValues("202") }

// statusClientLeft is never seen by anyone. It keeps abandoned requests out of
// the 200s in the metrics.
const statusClientLeft = 499

// Publisher sends one record and later calls done exactly once, when the
// record is stored or has failed.
type Publisher interface {
	Publish(rec *kgo.Record, done func(*kgo.Record, error))
}

type Receipt struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

type acceptedReply struct {
	Status        string  `json:"status"`
	TransactionID string  `json:"transaction_id"`
	Receipt       Receipt `json:"receipt"`
}

type errorReply struct {
	Error   string `json:"error"`
	Message string `json:"message"`
}

type Config struct {
	Publisher Publisher
	DB        Database
	Receipts  ReceiptReader
	// MaxPending limits how many payments may wait for Kafka at once, so
	// overload turns into quick 503s, not full memory.
	MaxPending int
	Timeout    time.Duration
	Log        *slog.Logger
	Checks     health.Checks
}

const (
	maxLookups = 16
	maxReports = 2
)

type server struct {
	pub      Publisher
	db       Database
	receipts ReceiptReader
	slots    chan struct{}
	lookups  chan struct{}
	reports  chan struct{}
	timeout  time.Duration
	log      *slog.Logger
}

// New builds the HTTP handler.
func New(c Config) http.Handler {
	s := &server{
		pub: c.Publisher, db: c.DB, receipts: c.Receipts, timeout: c.Timeout, log: c.Log,
		slots: make(chan struct{}, c.MaxPending), lookups: make(chan struct{}, maxLookups),
		reports: make(chan struct{}, maxReports),
	}
	mux := http.NewServeMux()
	mux.Handle("POST /transactions", promhttp.InstrumentHandlerDuration(requestSeconds, http.HandlerFunc(s.accept)))
	mux.HandleFunc("GET /transactions/{id}", s.lookup)
	mux.HandleFunc("GET /reports/decisions", s.decisionReport)
	mux.HandleFunc("GET /reports/merchants", s.merchantReport)
	health.Register(mux, c.Checks)
	return mux
}

func (s *server) accept(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, payment.MaxRequestBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.fail(w, http.StatusRequestEntityTooLarge, "too_large", "body is larger than 1024 bytes")
		} else {
			s.fail(w, http.StatusBadRequest, "unreadable_body", "could not read the body")
		}
		return
	}
	tx, err := payment.ParseRequest(body)
	if err != nil {
		s.fail(w, http.StatusBadRequest, "invalid_transaction", err.Error())
		return
	}
	if !screening.Supported(tx.RuleVersion) {
		s.fail(w, http.StatusBadRequest, "invalid_transaction", "rule_version is not supported")
		return
	}
	value, err := json.Marshal(payment.Accepted{Transaction: tx, AcceptedAt: time.Now().UTC().Truncate(time.Microsecond)})
	if err != nil {
		s.fail(w, http.StatusInternalServerError, "internal", "could not encode the transaction")
		return
	}

	select {
	case s.slots <- struct{}{}:
		pending.Inc()
	default:
		w.Header().Set("Retry-After", "1")
		s.fail(w, http.StatusServiceUnavailable, "overloaded", "too many payments are waiting; retry with the same transaction_id")
		return
	}

	type result struct {
		rec *kgo.Record
		err error
	}
	stored := make(chan result, 1)
	// The key picks the partition, so one account's payments stay in order.
	rec := &kgo.Record{Topic: kafka.TransactionsTopic, Key: []byte(tx.AccountID), Value: value}
	s.pub.Publish(rec, func(rec *kgo.Record, err error) {
		// Free the slot when Kafka is done, even if the client gave up earlier.
		<-s.slots
		pending.Dec()
		stored <- result{rec, err}
	})

	timer := time.NewTimer(s.timeout)
	defer timer.Stop()
	select {
	case res := <-stored:
		if res.err != nil {
			s.log.Error("Kafka did not confirm a transaction", "event_type", "api.publish.failed",
				"run_id", tx.RunID, "transaction_id", tx.TransactionID, "error", res.err.Error())
			s.fail(w, http.StatusServiceUnavailable, "not_confirmed", "Kafka did not confirm the payment; retry with the same transaction_id")
			return
		}
		// The only place that says "accepted", and Kafka already has the record.
		reply(w, http.StatusAccepted, acceptedReply{
			Status: "accepted", TransactionID: tx.TransactionID,
			Receipt: Receipt{Partition: res.rec.Partition, Offset: res.rec.Offset},
		})
	case <-timer.C:
		s.log.Error("Timed out waiting for Kafka", "event_type", "api.publish.timeout",
			"run_id", tx.RunID, "transaction_id", tx.TransactionID)
		s.fail(w, http.StatusGatewayTimeout, "unknown", "the payment may or may not be stored; retry with the same transaction_id")
	case <-r.Context().Done():
		// The client left. Kafka may still store the payment, which is fine:
		// nobody was told that it was accepted.
		w.WriteHeader(statusClientLeft)
	}
}

func (s *server) fail(w http.ResponseWriter, status int, code, message string) {
	if status < 500 {
		s.log.Warn("Rejected a request", "event_type", "api.request.rejected", "error_code", code, "error", message)
	}
	reply(w, status, errorReply{Error: code, Message: message})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
