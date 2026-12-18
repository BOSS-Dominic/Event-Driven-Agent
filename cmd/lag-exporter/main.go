// Command lag-exporter polls the Kafka consumer group lag and exposes it as
// Prometheus metrics on its own HTTP server.
//
// It is deliberately separate from the aggregator: the most common cause of
// high lag is the consumer being down, so the metric must not depend on the
// consumer process being alive.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/lag"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "lag-exporter")
	if err := run(logger); err != nil {
		logger.Error("lag-exporter exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	brokers := config.CSV("KAFKA_BOOTSTRAP", "localhost:29092")
	groupID := config.String("GROUP_ID", "aggregator")
	metricsAddr := config.String("METRICS_ADDR", ":9103")
	interval := config.Duration("LAG_POLL_INTERVAL", 15*time.Second)

	m := metrics.New()
	poller, err := lag.New(brokers, groupID, interval, m, logger)
	if err != nil {
		return fmt.Errorf("init lag poller: %w", err)
	}
	defer poller.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()
	go poller.Run(ctx)

	logger.Info("lag exporter started",
		"kafka_bootstrap", brokers, "group_id", groupID,
		"metrics_addr", metricsAddr, "interval", interval.String())

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("lag exporter shutting down", "reason", ctx.Err().Error())
	case runErr = <-errCh:
		logger.Error("lag exporter failed", "error", runErr)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown metrics server", "error", err)
	}
	return runErr
}
