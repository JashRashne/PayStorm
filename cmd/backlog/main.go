// backlog tells Prometheus how many messages each group still has to handle.
//
// It is separate from the workers on purpose. A stopped worker cannot report its
// own backlog, and that is when the number matters most.
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/JashRashne/PayStorm/internal/health"
	"github.com/JashRashne/PayStorm/internal/kafka"
	"github.com/JashRashne/PayStorm/internal/service"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() { service.Main("backlog", run) }

func run(ctx context.Context, log *slog.Logger) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(service.Brokers()...))
	if err != nil {
		return err
	}
	defer client.Close()
	prometheus.MustRegister(collector{kadm.NewClient(client)})
	stop, err := health.Serve(service.HealthAddr(), log, health.Checks{
		"kafka": func(ctx context.Context) error { return kafka.Ping(ctx, client) },
	})
	if err != nil {
		return err
	}
	defer stop()
	log.Info("Measuring backlogs", "event_type", "backlog.ready")
	<-ctx.Done()
	return nil
}

var backlog = prometheus.NewDesc("paystorm_backlog_messages",
	"Messages in Kafka that the group has not finished.", []string{"group"}, nil)

// collector asks Kafka each time Prometheus asks us, so a number is never old.
type collector struct{ admin *kadm.Client }

func (collector) Describe(ch chan<- *prometheus.Desc) { ch <- backlog }

func (c collector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	for group := range kafka.GroupTopic {
		n, err := kafka.Backlog(ctx, c.admin, group)
		if err != nil {
			// Fails the whole scrape, so the screen shows a gap, not a false zero.
			ch <- prometheus.NewInvalidMetric(backlog, err)
			return
		}
		ch <- prometheus.MustNewConstMetric(backlog, prometheus.GaugeValue, float64(n), group)
	}
}
