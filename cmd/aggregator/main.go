// Command aggregator consumes raw_events, applies idempotency, window
// suppression, retries and dead-lettering, and writes incidents for the agent.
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

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/aggregate"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/broker"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/store"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "aggregator")
	if err := run(logger); err != nil {
		logger.Error("aggregator exited with error", "error", err)
		os.Exit(1)
	}
}

// messageReader is the part of *kafka.Reader the consume loop needs. It is an
// interface so the commit/handle loop can be tested with a fake.
type messageReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}

// recordHandler settles one consumed record (normally *aggregate.Processor).
type recordHandler interface {
	Handle(context.Context, []byte, aggregate.RecordMeta) error
}

func run(logger *slog.Logger) error {
	brokers := config.CSV("KAFKA_BOOTSTRAP", "localhost:29092")
	rawTopic := config.String("RAW_TOPIC", "raw_events")
	incidentsTopic := config.String("INCIDENTS_TOPIC", "incidents")
	dlqTopic := config.String("DLQ_TOPIC", "dead_letter")
	groupID := config.String("GROUP_ID", "aggregator")
	redisAddr := config.String("REDIS_ADDR", "localhost:6379")
	redisPrefix := config.String("REDIS_PREFIX", "edap")
	metricsAddr := config.String("METRICS_ADDR", ":9102")

	// AGGREGATION_WINDOW=0 disables window suppression (eval "aggregation off").
	window := config.DurationSeconds("AGGREGATION_WINDOW", 300*time.Second)
	idempotencyTTL := config.Duration("IDEMPOTENCY_TTL", 24*time.Hour)
	maxAttempts := config.Int("RETRY_MAX_ATTEMPTS", 3)
	baseBackoff := config.Duration("RETRY_BASE_BACKOFF", 200*time.Millisecond)
	retryDelay := config.Duration("RETRY_DELAY", time.Second)

	// Telemetry is opt-in: without OTEL_EXPORTER_OTLP_ENDPOINT this is a no-op.
	shutdownTelemetry, err := telemetry.Init(context.Background(), "edap-aggregator")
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

	storeClient := store.NewRedisStore(redisAddr, redisPrefix)
	defer func() {
		if err := storeClient.Close(); err != nil {
			logger.Warn("close redis", "error", err)
		}
	}()
	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 5*time.Second)
	if err := storeClient.Ping(startupCtx); err != nil {
		cancelStartup()
		return fmt.Errorf("connect to redis at %s: %w", redisAddr, err)
	}
	cancelStartup()

	producer := broker.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Warn("close kafka producer", "error", err)
		}
	}()

	processor := aggregate.NewProcessor(aggregate.Config{
		IncidentsTopic: incidentsTopic,
		DLQTopic:       dlqTopic,
		Window:         window,
		IdempotencyTTL: idempotencyTTL,
		MaxAttempts:    maxAttempts,
		BaseBackoff:    baseBackoff,
	}, storeClient, producer, m, logger)

	reader := broker.NewReader(brokers, rawTopic, groupID)
	defer func() {
		if err := reader.Close(); err != nil {
			logger.Warn("close kafka reader", "error", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	// A failed metrics listener is reported through metricsErrCh; it must not
	// be mistaken for a clean shutdown (exit code stays non-zero).
	metricsErrCh := make(chan error, 1)
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErrCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()

	logger.Info("aggregator started",
		"kafka_bootstrap", brokers, "raw_topic", rawTopic, "incidents_topic", incidentsTopic,
		"dlq_topic", dlqTopic, "group_id", groupID, "redis_addr", redisAddr,
		"aggregation_window", window.String(), "max_attempts", maxAttempts, "metrics_addr", metricsAddr,
		"tracing_enabled", telemetry.Enabled(), "otel_endpoint", telemetry.Endpoint())

	consumeErrCh := make(chan error, 1)
	consumeDone := make(chan struct{})
	go func() {
		defer close(consumeDone)
		consumeErrCh <- consume(ctx, reader, processor, groupID, retryDelay, logger)
	}()

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("aggregator shutting down", "reason", ctx.Err().Error())
	case err := <-metricsErrCh:
		runErr = err
		logger.Error("metrics server failed, stopping consumer", "error", err)
		stop()
	case err := <-consumeErrCh:
		runErr = err
		if err != nil {
			logger.Error("consumer loop failed", "error", err)
		}
		stop()
	}

	// Wait for the consume loop to observe cancellation before closing the
	// reader and producer in the deferred calls above.
	<-consumeDone
	select {
	case err := <-consumeErrCh:
		if err != nil && runErr == nil {
			runErr = err
		}
	default:
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown metrics server", "error", err)
	}
	return runErr
}

// consume reads one record at a time, processes it, and commits its offset
// only after Handle succeeded. A record is never committed while it is
// unprocessed, so a crash or kill results in redelivery (at-least-once).
func consume(ctx context.Context, reader messageReader, processor recordHandler, groupID string, retryDelay time.Duration, logger *slog.Logger) error {
	if retryDelay <= 0 {
		retryDelay = time.Second
	}
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			logger.Error("fetch raw_events failed", "error", err)
			if !sleep(ctx, retryDelay) {
				return nil
			}
			continue
		}

		meta := aggregate.RecordMeta{
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.Offset,
			GroupID:   groupID,
		}

		// One consumer span per raw_events record. StartConsumerSpan extracts
		// the W3C traceparent from the real Kafka record headers, so this span
		// is a child of the gateway's producer span. Passing msgCtx (not ctx)
		// into processor.Handle makes the incident produce inside it a child of
		// this consumer span and injects the matching traceparent into the
		// incidents record headers. With tracing disabled this is a no-op.
		msgCtx, span := telemetry.StartConsumerSpan(
			ctx, msg.Topic, groupID, msg.Partition, msg.Offset, msg.Headers)

		// Handle retries transient processing failures and dead-letters poison
		// records itself. It only returns an error when the record could not be
		// settled (for example the DLQ produce failed), in which case we must
		// not commit the offset and should retry the same record.
		attempts := 0
		for {
			attempts++
			err := processor.Handle(msgCtx, msg.Value, meta)
			if err == nil {
				span.SetAttributes(attribute.Int("edap.handle_attempts", attempts))
				break
			}
			span.RecordError(err)
			if ctx.Err() != nil {
				span.SetAttributes(attribute.Int("edap.handle_attempts", attempts))
				span.SetStatus(codes.Error, "consumer cancelled before record settled")
				span.End()
				return nil
			}
			logger.Error("record not settled, retrying",
				"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
			if !sleep(ctx, retryDelay) {
				span.SetAttributes(attribute.Int("edap.handle_attempts", attempts))
				span.SetStatus(codes.Error, "consumer cancelled before record settled")
				span.End()
				return nil
			}
		}

		// Commit only the record we just settled. If the commit fails we retry
		// the commit; we never skip ahead and commit a higher offset.
		for {
			if err := reader.CommitMessages(ctx, msg); err == nil {
				break
			} else if ctx.Err() != nil {
				span.SetStatus(codes.Error, "consumer cancelled before offset commit")
				span.End()
				return nil
			} else {
				logger.Error("commit offset failed, retrying",
					"topic", msg.Topic, "partition", msg.Partition, "offset", msg.Offset, "error", err)
				if !sleep(ctx, retryDelay) {
					span.SetStatus(codes.Error, "consumer cancelled before offset commit")
					span.End()
					return nil
				}
			}
		}
		span.End()
	}
}

// sleep waits for d or until ctx is cancelled. It reports whether the wait
// completed.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
