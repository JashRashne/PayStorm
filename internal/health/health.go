// Package health answers two different questions about a program:
//
//   - /healthz: is it alive? If not, restarting it may help.
//   - /readyz: can it do its job right now? If not, something it needs is down,
//     and restarting it would not help.
//
// Keeping them apart matters. If "alive" also asked Kafka, one Kafka problem
// would restart every healthy program at the same time.
package health

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Checks holds one test for each thing a program cannot work without.
type Checks map[string]func(context.Context) error

// checkTimeout makes a frozen dependency count as down, not as a long wait.
const checkTimeout = 2 * time.Second

type report struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

// Register adds /healthz and /readyz.
func Register(mux *http.ServeMux, checks Checks) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, report{Status: "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), checkTimeout)
		defer cancel()
		results, ready := run(ctx, checks)
		if !ready {
			reply(w, http.StatusServiceUnavailable, report{"not_ready", results})
			return
		}
		reply(w, http.StatusOK, report{"ready", results})
	})
}

// run does every check at once, so that the slowest one sets the time.
func run(ctx context.Context, checks Checks) (map[string]string, bool) {
	var mu sync.Mutex
	var all sync.WaitGroup
	results, ready := make(map[string]string, len(checks)), true
	for name, check := range checks {
		all.Go(func() {
			err := check(ctx)
			mu.Lock()
			defer mu.Unlock()
			results[name] = "ok"
			if err != nil {
				// No details here: anyone who can reach the port can read this.
				results[name], ready = "unavailable", false
			}
		})
	}
	all.Wait()
	return results, ready
}

func reply(w http.ResponseWriter, code int, body report) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// Serve answers health checks and /metrics in the background, on a port that only
// Docker, Kubernetes, and Prometheus use. Call the returned function to stop it.
func Serve(addr string, log *slog.Logger, checks Checks) (stop func(), err error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	Register(mux, checks)
	mux.Handle("GET /metrics", promhttp.Handler())
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	go func() {
		if err := srv.Serve(listener); err != http.ErrServerClosed {
			log.Error("Health checks stopped", "event_type", "health.failed", "error", err.Error())
		}
	}()
	return func() { _ = srv.Close() }, nil
}
