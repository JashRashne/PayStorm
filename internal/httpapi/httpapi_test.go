package httpapi

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const good = `{"run_id":"r1","transaction_id":"019b4f00-0000-7000-8000-000000000001","account_id":"acc_1","merchant_id":"mer_1","currency":"INR","amount_minor":12550,"event_time":"2026-12-24T14:00:00Z","rule_version":1}`

type publishFunc func(*kgo.Record, func(*kgo.Record, error))

func (f publishFunc) Publish(r *kgo.Record, done func(*kgo.Record, error)) { f(r, done) }

func send(h http.Handler, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("POST", "/transactions", strings.NewReader(body)))
	return w
}

func newAPI(p publishFunc, pending int, timeout time.Duration) http.Handler {
	return New(Config{Publisher: p, MaxPending: pending, Timeout: timeout, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
}

func TestReplyWaitsForKafka(t *testing.T) {
	published := make(chan func(), 1)
	h := newAPI(func(r *kgo.Record, done func(*kgo.Record, error)) {
		published <- func() { r.Partition, r.Offset = 3, 42; done(r, nil) }
	}, 1, 5*time.Second)

	replied := make(chan *httptest.ResponseRecorder, 1)
	go func() { replied <- send(h, good) }()
	confirm := <-published
	select {
	case w := <-replied:
		t.Fatalf("replied %d before Kafka confirmed", w.Code)
	case <-time.After(50 * time.Millisecond):
	}
	confirm()
	w := <-replied
	if w.Code != http.StatusAccepted || !strings.Contains(w.Body.String(), `"partition":3,"offset":42`) {
		t.Fatalf("got %d %s", w.Code, w.Body)
	}
}

func TestKafkaFailureIsNot202(t *testing.T) {
	h := newAPI(func(r *kgo.Record, done func(*kgo.Record, error)) { done(r, errors.New("down")) }, 1, time.Second)
	if w := send(h, good); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d", w.Code)
	}
}

func TestTimeoutKeepsTheSlotUntilKafkaFinishes(t *testing.T) {
	var finish func()
	h := newAPI(func(r *kgo.Record, done func(*kgo.Record, error)) {
		if finish == nil {
			finish = func() { done(r, nil) }
		} else {
			done(r, nil)
		}
	}, 1, 10*time.Millisecond)

	if w := send(h, good); w.Code != http.StatusGatewayTimeout {
		t.Fatalf("slow Kafka: got %d", w.Code)
	}
	if w := send(h, good); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("limit reached: got %d", w.Code)
	}
	finish()
	if w := send(h, good); w.Code != http.StatusAccepted {
		t.Fatalf("after recovery: got %d", w.Code)
	}
}

func TestBadRequestsNeverReachKafka(t *testing.T) {
	h := newAPI(func(*kgo.Record, func(*kgo.Record, error)) { t.Error("published a bad request") }, 1, time.Second)
	for body, want := range map[string]int{
		`{`:                       http.StatusBadRequest,
		strings.Repeat("x", 2000): http.StatusRequestEntityTooLarge,
		strings.Replace(good, `"rule_version":1`, `"rule_version":9`, 1): http.StatusBadRequest,
	} {
		if w := send(h, body); w.Code != want {
			t.Errorf("got %d, want %d", w.Code, want)
		}
	}
}
