// Package toolservice implements the read-only gRPC data plane used by the
// Python MCP server. It can read Prometheus and Kubernetes state; every
// Kubernetes call is a Get/List operation.
package toolservice

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/kubernetes"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
)

// Config controls the tool-service.
type Config struct {
	PrometheusURL string
	// AllowedNamespaces restricts namespaced Kubernetes reads. Empty means all
	// namespaces are allowed (only sensible for local development).
	AllowedNamespaces []string
	RequestTimeout    time.Duration
}

// Service implements toolsv1.ToolServiceServer.
type Service struct {
	toolsv1.UnimplementedToolServiceServer

	cfg    Config
	k8s    kubernetes.Interface
	prom   *prometheusClient
	logger *slog.Logger

	allowed map[string]struct{}
}

// New builds a tool service. k8s may be nil only in tests that never call a
// Kubernetes RPC.
func New(cfg Config, k8s kubernetes.Interface, logger *slog.Logger) *Service {
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}
	allowed := make(map[string]struct{}, len(cfg.AllowedNamespaces))
	for _, ns := range cfg.AllowedNamespaces {
		if ns = strings.TrimSpace(ns); ns != "" {
			allowed[ns] = struct{}{}
		}
	}
	return &Service{
		cfg:     cfg,
		k8s:     k8s,
		prom:    newPrometheusClient(cfg.PrometheusURL, cfg.RequestTimeout),
		logger:  logger,
		allowed: allowed,
	}
}

// withTimeout applies the configured upstream timeout when the caller did not
// set a shorter deadline.
func (s *Service) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.cfg.RequestTimeout)
}

// checkNamespace enforces the read-only namespace allowlist. Cluster-scoped
// resources (nodes) and events for nodes do not call this.
func (s *Service) checkNamespace(ns string) error {
	if len(s.allowed) == 0 {
		return nil
	}
	if ns == "" {
		return status.Error(codes.InvalidArgument, "namespace is required")
	}
	if _, ok := s.allowed[ns]; !ok {
		return status.Errorf(codes.PermissionDenied, "namespace %q is not allowed for read-only tools", ns)
	}
	return nil
}
