// api accepts payments over HTTP and confirms them once Kafka has them.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/JashRashne/PayStorm/internal/health"
	"github.com/JashRashne/PayStorm/internal/httpapi"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/JashRashne/PayStorm/internal/storage"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("api", run) }

type publisher struct{ client *kgo.Client }

func (p publisher) Publish(rec *kgo.Record, done func(*kgo.Record, error)) {
	// Not the request's context: a client that hangs up must not cancel a write
	// that is already on its way. TryProduce fails at once if the buffer is full.
	p.client.TryProduce(context.Background(), rec, done)
}

func run(ctx context.Context, log *slog.Logger) error {
	maxPending, err := service.EnvInt("API_MAX_PENDING", 10_000)
	if err != nil {
		return err
	}
	client, err := kafka.NewProducer(service.Brokers(), maxPending)
	if err != nil {
		return err
	}
	defer client.Close()
	db, err := storage.OpenReader(ctx, service.DatabaseURL(), 4)
	if err != nil {
		return err
	}
	defer db.Close()

	// Not PostgreSQL: the API must keep accepting payments without it.
	checks := health.Checks{
		"kafka": func(ctx context.Context) error { return kafka.Ping(ctx, client) },
	}
	stopHealth, err := health.Serve(service.HealthAddr(), log, checks)
	if err != nil {
		return err
	}
	defer stopHealth()

	srv := &http.Server{
		Addr: service.Env("API_ADDR", ":8080"),
		Handler: httpapi.New(httpapi.Config{
			Publisher:  publisher{client},
			DB:         db,
			Receipts:   kafka.Receipts{Brokers: service.Brokers(), Client: client},
			MaxPending: maxPending,
			Timeout:    5 * time.Second,
			Log:        log,
			Checks:     checks,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Info("Listening", "event_type", "api.ready", "addr", srv.Addr)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	// Finish requests that are already waiting for Kafka before stopping.
	stopCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := srv.Shutdown(stopCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
