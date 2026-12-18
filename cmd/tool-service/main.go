// Command tool-service is the Go read-only data plane behind the Python MCP
// server. The agent never talks to the Kubernetes API directly: the MCP server
// calls this gRPC service for Prometheus queries, Kubernetes describe/logs/
// events and capacity calculations.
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

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/config"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/toolservice"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("service", "tool-service")
	if err := run(logger); err != nil {
		logger.Error("tool-service exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	grpcAddr := config.String("GRPC_ADDR", ":50051")
	metricsAddr := config.String("METRICS_ADDR", ":9104")
	prometheusURL := config.String("PROMETHEUS_URL", "http://127.0.0.1:9090")
	apiKey := config.String("TOOL_API_KEY", "")
	requestTimeout := config.Duration("REQUEST_TIMEOUT", 10*time.Second)
	qps := config.Int("RATE_LIMIT_QPS", 10)
	burst := config.Int("RATE_LIMIT_BURST", 20)
	namespaces := config.CSV("ALLOWED_NAMESPACES", "faults")
	if len(namespaces) == 1 && namespaces[0] == "*" {
		namespaces = nil // explicit opt-in to all namespaces
	} else if len(namespaces) == 0 {
		namespaces = []string{"faults"}
	}

	k8s, err := loadKubeClient()
	if err != nil {
		return fmt.Errorf("init kubernetes client: %w", err)
	}

	m := metrics.New()
	var limiter *rate.Limiter
	if qps > 0 {
		limiter = rate.NewLimiter(rate.Limit(qps), maxInt(burst, 1))
	}

	svc := toolservice.New(toolservice.Config{
		PrometheusURL:     prometheusURL,
		AllowedNamespaces: namespaces,
		RequestTimeout:    requestTimeout,
	}, k8s, logger)

	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", grpcAddr, err)
	}

	grpcServer := grpc.NewServer(grpc.UnaryInterceptor(toolservice.UnaryServerInterceptor(toolservice.InterceptorConfig{
		APIKey:  apiKey,
		Limiter: limiter,
		Logger:  logger,
		Metrics: m,
	})))
	toolsv1.RegisterToolServiceServer(grpcServer, svc)

	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(grpcServer, healthServer)
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus("edap.tools.v1.ToolService", healthpb.HealthCheckResponse_SERVING)
	reflection.Register(grpcServer)

	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           m.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errCh := make(chan error, 2)
	go func() {
		if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", err)
		}
	}()
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			errCh <- fmt.Errorf("grpc server: %w", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Info("tool-service started",
		"grpc_addr", grpcAddr, "metrics_addr", metricsAddr, "prometheus_url", prometheusURL,
		"allowed_namespaces", namespaces, "auth_enabled", apiKey != "",
		"rate_limit_qps", qps, "request_timeout", requestTimeout.String())

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("tool-service shutting down", "reason", ctx.Err().Error())
	case runErr = <-errCh:
		logger.Error("tool-service failed", "error", runErr)
		stop()
	}

	grpcServer.GracefulStop()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Warn("shutdown metrics server", "error", err)
	}
	return runErr
}

func loadKubeClient() (kubernetes.Interface, error) {
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		cfg, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("in-cluster config: %w", err)
		}
		client, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			return nil, fmt.Errorf("create in-cluster client: %w", err)
		}
		return client, nil
	}

	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{}
	if contextName := strings.TrimSpace(os.Getenv("K8S_CONTEXT")); contextName != "" {
		overrides.CurrentContext = contextName
	}
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	return client, nil
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
