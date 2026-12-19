// Command executor consumes proposed actions from Kafka, enforces the
// approval state machine, executes actions in simulation (it never writes to
// Kubernetes) and persists action state plus an append-only audit trail in
// Postgres.
//
// The HTTP API exposes health, action reads and the human approve/reject
// decisions; Prometheus metrics are served on a separate listener.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/broker"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/executor"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/policy"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "executor")
	if err := run(logger); err != nil {
		logger.Error("executor exited with error", "error", err)
		os.Exit(1)
	}
}

// messageReader is the part of *kafka.Reader the consume loop needs. It is an
// interface so the commit/handle loop can be tested with a fake.
type messageReader interface {
	FetchMessage(context.Context) (kafka.Message, error)
	CommitMessages(context.Context, ...kafka.Message) error
}

// recordHandler settles one consumed record (normally *executor.Processor).
type recordHandler interface {
	Handle(context.Context, []byte, executor.RecordMeta) error
}

func run(logger *slog.Logger) error {
	brokers := config.CSV("KAFKA_BOOTSTRAP", "localhost:29092")
	actionsTopic := config.String("ACTIONS_TOPIC", "actions")
	groupID := config.String("GROUP_ID", "executor")
	dlqTopic := config.String("DLQ_TOPIC", "dead_letter")
	// Local dev default matches deploy/compose.yml (port 5433, dev-only
	// credentials). Real deployments must override POSTGRES_DSN.
	postgresDSN := config.String("POSTGRES_DSN", "postgres://edap:edap@localhost:5433/edap?sslmode=disable")
	migrationsDir := config.String("EXECUTOR_MIGRATIONS_DIR", "deploy/postgres/migrations")
	httpAddr := config.String("HTTP_ADDR", ":18070")
	metricsAddr := config.String("METRICS_ADDR", ":9106")
	// EXECUTOR_AUTO_APPROVE=true is the automated-evaluation mode: approve and
	// simulate every action (including requires_approval=true) at ingest. The
	// default keeps human approval for requires_approval=true actions.
	autoApprove, err := envBool("EXECUTOR_AUTO_APPROVE", false)
	if err != nil {
		return err
	}
	maxAttempts := config.Int("RETRY_MAX_ATTEMPTS", 3)
	baseBackoff := config.Duration("RETRY_BASE_BACKOFF", 200*time.Millisecond)
	retryDelay := config.Duration("RETRY_DELAY", time.Second)

	// Real Kubernetes execution is strictly opt-in. Default is simulated, which
	// never talks to a cluster. EXECUTOR_API_TOKEN and EXECUTOR_NOTIFY_WEBHOOK_URL
	// are optional; both are treated as secrets and never logged.
	backend := strings.ToLower(config.String("EXECUTOR_BACKEND", executor.ExecutionModeSimulated))
	policyPath := config.String("EXECUTOR_POLICY_PATH", policy.DefaultPolicyPath)
	allowedNamespaces := config.CSV("EXECUTOR_ALLOWED_NAMESPACES", strings.Join(policy.DefaultAllowedNamespaces, ","))
	verifyTimeout := config.Duration("EXECUTOR_VERIFY_TIMEOUT", executor.DefaultVerifyTimeout)
	verifyPollInterval := config.Duration("EXECUTOR_VERIFY_POLL_INTERVAL", executor.DefaultVerifyPollInterval)
	apiToken := strings.TrimSpace(os.Getenv("EXECUTOR_API_TOKEN"))
	notifyWebhookURL := strings.TrimSpace(os.Getenv("EXECUTOR_NOTIFY_WEBHOOK_URL"))

	// Build the executor backend and the OPA policy gate before touching
	// Postgres/Kafka: a bad EXECUTOR_BACKEND, a malformed Rego policy or an
	// unusable kubeconfig must fail startup, not an individual approval.
	backendExec, policyGate, err := buildExecutor(backend, policyPath, allowedNamespaces, verifyTimeout, verifyPollInterval, logger)
	if err != nil {
		return err
	}
	var notifier executor.Notifier
	if notifyWebhookURL != "" {
		webhook, nerr := executor.NewWebhookNotifier(notifyWebhookURL, executor.DefaultNotifyTimeout, logger)
		if nerr != nil {
			return fmt.Errorf("EXECUTOR_NOTIFY_WEBHOOK_URL: %w", nerr)
		}
		notifier = webhook
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Telemetry is opt-in: without OTEL_EXPORTER_OTLP_ENDPOINT this is a no-op.
	shutdownTelemetry, telErr := telemetry.Init(ctx, "edap-executor")
	if telErr != nil {
		logger.Warn("tracing disabled: telemetry init failed", "error", telErr)
	} else {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdownTelemetry(shutdownCtx); err != nil {
				logger.Warn("shutdown telemetry", "error", err)
			}
		}()
	}

	// Postgres is the durable source of truth for action state and audit.
	// Connect + apply idempotent migrations before consuming anything: an
	// action is never acknowledged before its state is persisted.
	storeCtx, cancelStore := context.WithTimeout(ctx, 20*time.Second)
	store, err := executor.NewPostgresStore(storeCtx, postgresDSN, migrationsDir)
	cancelStore()
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			logger.Warn("close postgres", "error", err)
		}
	}()

	m := executor.NewMetrics()
	svc := executor.NewService(store, backendExec, m, executor.ServiceConfig{
		AutoApprove: autoApprove,
		Policy:      policyGate,
		Notifier:    notifier,
	}, logger)

	gaugeCtx, cancelGauge := context.WithTimeout(ctx, 5*time.Second)
	if err := svc.RefreshGauges(gaugeCtx); err != nil {
		logger.Warn("initial action state gauges unavailable", "error", err)
	}
	cancelGauge()

	// The DLQ producer is only used for poison records and exhausted retries;
	// the envelope is the shared model.DeadLetter contract.
	producer := broker.NewProducer(brokers)
	defer func() {
		if err := producer.Close(); err != nil {
			logger.Warn("close kafka producer", "error", err)
		}
	}()

	processor := executor.NewProcessor(executor.ProcessorConfig{
		DLQTopic:    dlqTopic,
		MaxAttempts: maxAttempts,
		BaseBackoff: baseBackoff,
	}, svc, producer, m, logger)

	reader := broker.NewReader(brokers, actionsTopic, groupID)
	defer func() {
		if err := reader.Close(); err != nil {
			logger.Warn("close kafka reader", "error", err)
		}
	}()

	// Bind both listeners synchronously so a port conflict fails startup before
	// any Kafka record is fetched. The HTTP approval API is as essential as the
	// consumer: if it cannot bind, the process exits non-zero rather than
	// silently parking every action in pending_approval.
	api := executor.NewAPIWithConfig(svc, executor.APIConfig{Token: apiToken}, logger)
	// Server spans for the approval API (POST /actions/{id}/approve|reject and
	// the read endpoints). An incoming traceparent is honoured as the parent;
	// otherwise the request starts its own trace. Pass-through when disabled.
	//
	// An approve request runs the Kubernetes write and its verification inside
	// the request; with the real backend that can take up to
	// EXECUTOR_VERIFY_TIMEOUT, so the write timeout is raised to cover the
	// verification budget (the simulated backend keeps the 30s default).
	writeTimeout := 30 * time.Second
	if backend == executor.ExecutionModeKubernetes && verifyTimeout+15*time.Second > writeTimeout {
		writeTimeout = verifyTimeout + 15*time.Second
	}
	httpSrv := &http.Server{
		Handler:           telemetry.HTTPMiddleware(api.Handler()),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       60 * time.Second,
	}
	httpLn, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return fmt.Errorf("listen HTTP_ADDR %s: %w", httpAddr, err)
	}
	metricsSrv := &http.Server{
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	metricsLn, err := net.Listen("tcp", metricsAddr)
	if err != nil {
		_ = httpLn.Close()
		return fmt.Errorf("listen METRICS_ADDR %s: %w", metricsAddr, err)
	}

	httpErrCh := make(chan error, 1)
	go func() {
		if err := httpSrv.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErrCh <- fmt.Errorf("HTTP API server: %w", err)
		}
	}()
	metricsErrCh := make(chan error, 1)
	go func() {
		if err := metricsSrv.Serve(metricsLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			metricsErrCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()

	startupFields := []any{
		"kafka_bootstrap", brokers, "actions_topic", actionsTopic, "group_id", groupID,
		"dlq_topic", dlqTopic, "http_addr", httpAddr, "metrics_addr", metricsAddr,
		"auto_approve", autoApprove, "migrations_dir", migrationsDir,
		"max_attempts", maxAttempts, "postgres", "connected",
		"execution_mode", backend,
		"api_auth_enabled", apiToken != "",
		"notify_webhook_enabled", notifier != nil,
		"tracing_enabled", telemetry.Enabled(), "otel_endpoint", telemetry.Endpoint(),
	}
	if backend == executor.ExecutionModeKubernetes {
		startupFields = append(startupFields,
			"policy_path", policyPath,
			"allowed_namespaces", allowedNamespaces,
			"verify_timeout", verifyTimeout.String(),
			"verify_poll_interval", verifyPollInterval.String(),
		)
	}
	logger.Info("executor started", startupFields...)

	consumeErrCh := make(chan error, 1)
	consumeDone := make(chan struct{})
	go func() {
		defer close(consumeDone)
		consumeErrCh <- consume(ctx, reader, processor, groupID, retryDelay, logger)
	}()

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("executor shutting down", "reason", ctx.Err().Error())
	case err := <-httpErrCh:
		runErr = err
		logger.Error("HTTP API server failed, stopping consumer", "error", err)
		stop()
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

	// Wait for the consume loop to observe cancellation before the deferred
	// reader/producer/store closes run.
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
	if err := httpSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown HTTP API server", "error", err)
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown metrics server", "error", err)
	}
	return runErr
}

// consume reads one actions record at a time, settles it, and commits its
// offset only after Handle succeeded. A record is never committed while it is
// unprocessed, so a crash or kill results in redelivery (at-least-once) and
// the action_id uniqueness makes that redelivery safe.
func consume(ctx context.Context, reader messageReader, handler recordHandler, groupID string, retryDelay time.Duration, logger *slog.Logger) error {
	if retryDelay <= 0 {
		retryDelay = time.Second
	}
	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			logger.Error("fetch actions failed", "error", err)
			if !sleep(ctx, retryDelay) {
				return nil
			}
			continue
		}

		meta := executor.RecordMeta{
			Topic:     msg.Topic,
			Partition: msg.Partition,
			Offset:    msg.Offset,
			GroupID:   groupID,
		}

		// One consumer span per actions record: the W3C traceparent in the real
		// Kafka record headers (injected by the Python consumer's producer)
		// makes this span a child of the agent's produce span. Ingest — and, in
		// EXECUTOR_AUTO_APPROVE mode, the simulated execute — runs inside it.
		msgCtx, span := telemetry.StartConsumerSpan(
			ctx, msg.Topic, groupID, msg.Partition, msg.Offset, msg.Headers)

		// Handle retries transient ingest failures and dead-letters poison
		// records itself. It only returns an error when the record could not be
		// settled (for example the DLQ produce failed), in which case we must
		// not commit the offset and should retry the same record.
		attempts := 0
		for {
			attempts++
			err := handler.Handle(msgCtx, msg.Value, meta)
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
			logger.Error("action record not settled, retrying",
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

// buildExecutor selects and wires the executor backend. Simulated (default)
// never touches Kubernetes and needs no policy. Kubernetes requires a valid
// Rego policy (the gate) and a usable client config; both are validated here so
// a misconfiguration fails process startup rather than an approval.
func buildExecutor(backend, policyPath string, allowedNamespaces []string, verifyTimeout, verifyPollInterval time.Duration, logger *slog.Logger) (executor.Executor, *policy.Evaluator, error) {
	switch backend {
	case executor.ExecutionModeSimulated:
		return executor.NewSimulatedExecutor(), nil, nil
	case executor.ExecutionModeKubernetes:
		if len(allowedNamespaces) == 0 {
			return nil, nil, fmt.Errorf("EXECUTOR_ALLOWED_NAMESPACES must contain at least one namespace for EXECUTOR_BACKEND=kubernetes")
		}
		gate, err := policy.NewEvaluator(policyPath, allowedNamespaces, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("load EXECUTOR_POLICY_PATH %q: %w", policyPath, err)
		}
		kube, err := executor.NewKubernetesExecutorFromEnv(executor.KubernetesConfig{
			VerifyTimeout: verifyTimeout,
			PollInterval:  verifyPollInterval,
		}, logger)
		if err != nil {
			return nil, nil, err
		}
		return kube, gate, nil
	default:
		return nil, nil, fmt.Errorf("invalid EXECUTOR_BACKEND=%q (want %q or %q)", backend, executor.ExecutionModeSimulated, executor.ExecutionModeKubernetes)
	}
}

// envBool parses a boolean environment variable. Unset or empty returns def;
// invalid values are an error so a typo cannot silently change the approval
// policy.
func envBool(key string, def bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def, nil
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("invalid %s=%q (want true/false)", key, raw)
	}
}
