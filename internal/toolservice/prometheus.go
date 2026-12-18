package toolservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
)

const maxPrometheusResponseBytes = 4 << 20

type prometheusClient struct {
	baseURL string
	client  *http.Client
	timeout time.Duration
}

func newPrometheusClient(baseURL string, timeout time.Duration) *prometheusClient {
	return &prometheusClient{
		baseURL: strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		client:  &http.Client{Timeout: timeout},
		timeout: timeout,
	}
}

// QueryPrometheus implements the instant PromQL query tool.
func (s *Service) QueryPrometheus(ctx context.Context, req *toolsv1.QueryPrometheusRequest) (*toolsv1.QueryPrometheusResponse, error) {
	query := strings.TrimSpace(req.GetQuery())
	if query == "" {
		return nil, status.Error(codes.InvalidArgument, "query is required")
	}
	if len(query) > 8192 {
		return nil, status.Error(codes.InvalidArgument, "query is too long (max 8192 bytes)")
	}

	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	samples, resultType, raw, err := s.prom.queryInstant(ctx, query, req.GetTime())
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, status.Error(codes.DeadlineExceeded, "prometheus query timed out")
		}
		s.logger.Warn("prometheus query failed", "query", truncate(query, 200), "error", err)
		return nil, status.Errorf(codes.Unavailable, "prometheus query failed: %v", err)
	}
	return &toolsv1.QueryPrometheusResponse{
		Samples:    samples,
		ResultType: resultType,
		RawJson:    raw,
	}, nil
}

func (c *prometheusClient) queryInstant(ctx context.Context, query string, at *timestamppb.Timestamp) ([]*toolsv1.MetricSample, string, string, error) {
	if c.baseURL == "" {
		return nil, "", "", fmt.Errorf("PROMETHEUS_URL is empty")
	}

	vals := url.Values{}
	vals.Set("query", query)
	if at != nil && at.IsValid() {
		vals.Set("time", strconv.FormatFloat(float64(at.AsTime().UnixNano())/1e9, 'f', 3, 64))
	}
	endpoint := c.baseURL + "/api/v1/query?" + vals.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, "", "", err
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, "", "", err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPrometheusResponseBytes))
	if err != nil {
		return nil, "", "", fmt.Errorf("read prometheus response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", "", fmt.Errorf("prometheus HTTP %d: %s", resp.StatusCode, truncate(string(body), 300))
	}

	var envelope struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, "", "", fmt.Errorf("decode prometheus response: %w", err)
	}
	if envelope.Status != "success" {
		return nil, "", "", fmt.Errorf("prometheus error: %s", envelope.Error)
	}

	raw := string(envelope.Data.Result)
	samples, err := decodePrometheusResult(envelope.Data.ResultType, envelope.Data.Result)
	if err != nil {
		return nil, "", "", err
	}
	return samples, envelope.Data.ResultType, raw, nil
}

func decodePrometheusResult(resultType string, raw json.RawMessage) ([]*toolsv1.MetricSample, error) {
	switch resultType {
	case "vector":
		var vector []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]any            `json:"value"`
		}
		if err := json.Unmarshal(raw, &vector); err != nil {
			return nil, fmt.Errorf("decode vector: %w", err)
		}
		samples := make([]*toolsv1.MetricSample, 0, len(vector))
		for _, item := range vector {
			sample, err := sampleFromPair(item.Metric, item.Value)
			if err != nil {
				return nil, err
			}
			samples = append(samples, sample)
		}
		return samples, nil

	case "scalar":
		var pair [2]any
		if err := json.Unmarshal(raw, &pair); err != nil {
			return nil, fmt.Errorf("decode scalar: %w", err)
		}
		sample, err := sampleFromPair(map[string]string{"type": "scalar"}, pair)
		if err != nil {
			return nil, err
		}
		return []*toolsv1.MetricSample{sample}, nil

	default:
		// Instant queries of type "string" or "matrix" are not useful to the
		// agent; return an explicit error instead of an empty success.
		return nil, fmt.Errorf("unsupported prometheus result type %q", resultType)
	}
}

func sampleFromPair(metric map[string]string, pair [2]any) (*toolsv1.MetricSample, error) {
	tsSeconds, ok := pair[0].(float64)
	if !ok {
		return nil, fmt.Errorf("unexpected prometheus timestamp %v", pair[0])
	}
	valueString, ok := pair[1].(string)
	if !ok {
		return nil, fmt.Errorf("unexpected prometheus value %v", pair[1])
	}
	value, err := strconv.ParseFloat(valueString, 64)
	if err != nil {
		// NaN/Inf are valid Prometheus values.
		switch valueString {
		case "NaN":
			value = 0
		default:
			return nil, fmt.Errorf("parse prometheus value %q: %w", valueString, err)
		}
	}
	return &toolsv1.MetricSample{
		Labels:      metric,
		Value:       value,
		TimestampMs: int64(tsSeconds * 1000),
	}, nil
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
