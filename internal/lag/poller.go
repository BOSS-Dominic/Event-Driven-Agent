// Package lag periodically polls the aggregator consumer group's lag through
// the Kafka admin protocol and publishes it as a Prometheus gauge. The
// aggregator only knows its own progress, so the group offsets are read
// through kadm rather than from the kafka-go reader.
package lag

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
)

// Poller refreshes consumer lag on an interval.
type Poller struct {
	client   *kgo.Client
	admin    *kadm.Client
	group    string
	interval time.Duration
	logger   *slog.Logger
	metrics  *metrics.Metrics
}

// New creates a Poller. The kgo client is owned by the Poller.
func New(brokers []string, group string, interval time.Duration, m *metrics.Metrics, logger *slog.Logger) (*Poller, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, fmt.Errorf("create kafka admin client: %w", err)
	}
	if interval <= 0 {
		interval = 15 * time.Second
	}
	return &Poller{
		client:   client,
		admin:    kadm.NewClient(client),
		group:    group,
		interval: interval,
		logger:   logger,
		metrics:  m,
	}, nil
}

// Close releases the Kafka client.
func (p *Poller) Close() {
	p.client.Close()
}

// Run polls immediately and then on every interval until ctx is cancelled.
func (p *Poller) Run(ctx context.Context) {
	p.refresh(ctx)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.refresh(ctx)
		}
	}
}

func (p *Poller) refresh(parent context.Context) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()

	lags, err := p.admin.Lag(ctx, p.group)
	if err != nil {
		p.metrics.LagPollErrors.Inc()
		p.logger.Warn("poll consumer lag", "group", p.group, "error", err)
		return
	}

	p.metrics.ConsumerLag.Reset()
	for _, groupLag := range lags {
		if err := groupLag.Error(); err != nil {
			p.metrics.LagPollErrors.Inc()
			p.logger.Warn("consumer group lag unavailable", "group", groupLag.Group, "error", err)
			continue
		}
		for _, partition := range groupLag.Lag.Sorted() {
			if partition.Err != nil {
				p.metrics.LagPollErrors.Inc()
				p.logger.Warn("partition lag unavailable",
					"topic", partition.Topic, "partition", partition.Partition, "error", partition.Err)
				continue
			}
			p.metrics.ConsumerLag.WithLabelValues(
				p.group, partition.Topic, strconv.Itoa(int(partition.Partition)),
			).Set(float64(partition.Lag))
		}
	}
}
