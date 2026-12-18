package toolservice

import (
	"context"
	"crypto/subtle"
	"log/slog"
	"strings"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
)

// InterceptorConfig configures authentication, rate limiting, audit logging
// and Prometheus metrics for unary tool RPCs.
type InterceptorConfig struct {
	// APIKey, when non-empty, requires the caller to send it as
	// "authorization: Bearer <key>" metadata or "x-api-key: <key>".
	APIKey  string
	Limiter *rate.Limiter
	Logger  *slog.Logger
	Metrics *metrics.Metrics
}

// UnaryServerInterceptor enforces auth and rate limits, records metrics and
// writes one structured audit log line per tool call. The audit line includes
// the target resource but never the API key.
func UnaryServerInterceptor(cfg InterceptorConfig) grpc.UnaryServerInterceptor {
	apiKey := strings.TrimSpace(cfg.APIKey)
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		method := info.FullMethod

		resp, err := func() (any, error) {
			if apiKey != "" && !authorized(ctx, apiKey) {
				return nil, status.Error(codes.Unauthenticated, "missing or invalid tool-service API key")
			}
			if cfg.Limiter != nil && !cfg.Limiter.Allow() {
				return nil, status.Error(codes.ResourceExhausted, "tool-service rate limit exceeded")
			}
			return handler(ctx, req)
		}()

		code := status.Code(err)
		elapsed := time.Since(started)

		methodName := strings.TrimPrefix(method, "/edap.tools.v1.ToolService/")
		if cfg.Metrics != nil {
			cfg.Metrics.ToolRequests.WithLabelValues(methodName, code.String()).Inc()
			cfg.Metrics.ToolDuration.WithLabelValues(methodName).Observe(elapsed.Seconds())
		}

		attrs := []any{
			"audit", true,
			"method", method,
			"code", code.String(),
			"duration_ms", elapsed.Milliseconds(),
		}
		if p, ok := peer.FromContext(ctx); ok {
			attrs = append(attrs, "remote", p.Addr.String())
		}
		attrs = append(attrs, auditAttrs(req)...)
		if err != nil {
			attrs = append(attrs, "error", err.Error())
			cfg.Logger.Warn("tool call", attrs...)
		} else {
			cfg.Logger.Info("tool call", attrs...)
		}
		return resp, err
	}
}

func authorized(ctx context.Context, want string) bool {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false
	}
	for _, v := range md.Get("x-api-key") {
		if tokenEqual(v, want) {
			return true
		}
	}
	for _, v := range md.Get("authorization") {
		if strings.HasPrefix(strings.ToLower(v), "bearer ") && tokenEqual(v[7:], want) {
			return true
		}
	}
	return false
}

func tokenEqual(got, want string) bool {
	if len(got) != len(want) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(want)) == 1
}

func auditAttrs(req any) []any {
	switch r := req.(type) {
	case *toolsv1.QueryPrometheusRequest:
		return []any{"query", truncate(r.GetQuery(), 200)}
	case *toolsv1.DescribeKubernetesRequest:
		return []any{"kind", r.GetKind(), "namespace", r.GetNamespace(), "name", r.GetName()}
	case *toolsv1.GetPodLogsRequest:
		return []any{"namespace", r.GetNamespace(), "pod", r.GetPod(), "container", r.GetContainer(), "tail_lines", r.GetTailLines()}
	case *toolsv1.ListKubernetesEventsRequest:
		return []any{"namespace", r.GetNamespace(), "kind", r.GetKind(), "name", r.GetName()}
	case *toolsv1.CalculateCapacityRequest:
		return []any{"target_qps", r.GetTargetQps(), "tokens_per_request", r.GetTokensPerRequest()}
	default:
		return nil
	}
}
