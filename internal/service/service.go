// Package service holds what every PayStorm program needs: settings from the
// environment, JSON logs, and a clean stop.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Revision is the Git commit, filled in at build time.
var Revision = "dev"

// Main runs one program until it finishes, fails, or is asked to stop.
func Main(name string, run func(ctx context.Context, log *slog.Logger) error) {
	log := newLogger(name)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	log.Info("Starting", "event_type", name+".starting")
	err := run(ctx, log)
	stop()
	if err != nil {
		log.Error("Stopped by an error", "event_type", name+".failed", "error", err.Error())
		os.Exit(1)
	}
	log.Info("Stopped", "event_type", name+".stopped")
}

func newLogger(name string) *slog.Logger {
	host, _ := os.Hostname()
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.TimeKey:
				return slog.String("timestamp_utc", a.Value.Time().UTC().Format(time.RFC3339Nano))
			case slog.LevelKey:
				a.Key = "severity"
			case slog.MessageKey:
				a.Key = "message"
			}
			return a
		},
	})).With("service", name, "host_id", host, "code_revision", Revision)
}

func Env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func EnvInt(key string, fallback int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s must be a positive number, got %q", key, v)
	}
	return n, nil
}

func Brokers() []string { return strings.Split(Env("KAFKA_BROKERS", "localhost:9092"), ",") }

// HealthAddr is where every program answers health checks and /metrics.
func HealthAddr() string { return Env("HEALTH_ADDR", ":8081") }

// LatencyBuckets are the histogram limits in seconds. The API and the load
// generator share them, so that their percentiles can be compared.
var LatencyBuckets = []float64{.001, .002, .003, .005, .0075, .01, .015, .02, .03, .05, .075, .1, .15, .25, .5, 1, 2, 5, 10}

func DatabaseURL() string {
	return Env("DATABASE_URL", "postgres://paystorm:paystorm@localhost:5433/paystorm")
}
