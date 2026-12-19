// Command gateway receives Alertmanager webhooks and writes normalized events
// to Kafka raw_events. It is the only host-facing entry point of the pipeline.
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

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/broker"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/gateway"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "gateway")
	if err := run(logger); err != nil {
		logger.Error("gateway exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	brokers := config.CSV("KAFKA_BOOTSTRAP", "localhost:29092")
	rawTopic := config.String("RAW_TOPIC", "raw_events")
	httpAddr := config.String("HTTP_ADDR", ":18000")
	metricsAddr := config.String("METRICS_ADDR", ":9101")

	// Telemetry is opt-in: without OTEL_EXPORTER_OTLP_ENDPOINT this is a no-op
	// and the service behaves exactly as before. A bad endpoint only disables
	// tracing; it never prevents the gateway from serving webhooks.
	shutdownTelemetry, err := telemetry.Init(context.Background(), "edap-gateway")
	if err != nil {
		logger.Warn("tracing disabled: telemetry init failed", "error", err)
	} else {
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTelemetry(ctx); err != nil {
				logger.Warn("shutdown telemetry", "error", err)
			}
		}()
	}

	m := metrics.New()
	producer := broker.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Warn("close kafka producer", "error", err)
		}
	}()

	webhook := gateway.NewHandler(gateway.Config{RawTopic: rawTopic}, producer, logger, m)

	webhookMux := http.NewServeMux()
	// One server span per webhook call. An incoming W3C traceparent header is
	// honoured as the parent; the span context then flows into Kafka record
	// headers via broker.Producer. When tracing is disabled this middleware is
	// a pure pass-through.
	webhookMux.Handle("/webhook", telemetry.HTTPMiddleware(webhook))
	webhookMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintln(w, "ok")
	})

	webhookSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           webhookMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 2)
	go serve("webhook", webhookSrv, errCh)
	go serve("metrics", metricsSrv, errCh)

	logger.Info("gateway started",
		"http_addr", httpAddr, "metrics_addr", metricsAddr,
		"kafka_bootstrap", brokers, "raw_topic", rawTopic,
		"tracing_enabled", telemetry.Enabled(), "otel_endpoint", telemetry.Endpoint())

	select {
	case <-ctx.Done():
		logger.Info("gateway shutting down", "reason", ctx.Err().Error())
	case err := <-errCh:
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := webhookSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("shutdown webhook server", "error", err)
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("shutdown metrics server", "error", err)
	}
	return nil
}

func serve(name string, srv *http.Server, errCh chan<- error) {
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		errCh <- fmt.Errorf("%s server: %w", name, err)
	}
}
