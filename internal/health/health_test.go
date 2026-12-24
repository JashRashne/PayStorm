package health

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func get(path string, checks Checks) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	Register(mux, checks)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
	return w
}

func up(context.Context) error   { return nil }
func down(context.Context) error { return errors.New("secret-host refused") }

func TestReadyNeedsEveryCheck(t *testing.T) {
	if w := get("/readyz", Checks{"kafka": up, "postgresql": up}); w.Code != http.StatusOK {
		t.Errorf("all up: got %d %s", w.Code, w.Body)
	}
	w := get("/readyz", Checks{"kafka": up, "postgresql": down})
	body := w.Body.String()
	if w.Code != http.StatusServiceUnavailable ||
		!strings.Contains(body, `"kafka":"ok"`) || !strings.Contains(body, `"postgresql":"unavailable"`) {
		t.Errorf("one down: got %d %s", w.Code, body)
	}
	if strings.Contains(body, "secret-host") {
		t.Errorf("the reply shows internal details: %s", body)
	}
}

// Restarting a program cannot repair Kafka, so it must still count as alive.
func TestAliveEvenWhenNotReady(t *testing.T) {
	if w := get("/healthz", Checks{"kafka": down}); w.Code != http.StatusOK {
		t.Errorf("got %d", w.Code)
	}
}

// A frozen server neither answers nor refuses.
func TestFrozenDependencyIsNotReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		w := get("/readyz", Checks{"kafka": func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}})
		if w.Code != http.StatusServiceUnavailable || time.Since(start) != checkTimeout {
			t.Errorf("got %d after %v", w.Code, time.Since(start))
		}
	})
}
