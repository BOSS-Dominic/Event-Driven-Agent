// Package faulthttp implements a small HTTP service used to inject real 5xx
// faults. The /api route plays the gateway and calls /backend with either a
// short timeout (backend-timeout variant) or several immediate retries
// (retry-storm variant). Everything is a real HTTP request and real Prometheus
// metric; there is no random failure synthesis.
package faulthttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Mode string

const (
	ModeOK         Mode = "ok"
	ModeTimeout    Mode = "timeout"
	ModeRetryStorm Mode = "retry_storm"
)

// ParseMode accepts the three documented modes and a couple of friendly
// spellings used in scripts.
func ParseMode(raw string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "ok", "normal":
		return ModeOK, nil
	case "timeout", "backend_timeout", "backend-timeout":
		return ModeTimeout, nil
	case "retry_storm", "retry-storm", "retry":
		return ModeRetryStorm, nil
	default:
		return "", fmt.Errorf("unknown fault mode %q (want ok, timeout or retry_storm)", raw)
	}
}

type Config struct {
	BackendURL            string
	AttemptTimeout        time.Duration
	TimeoutAttemptTimeout time.Duration
	BackendTimeout        time.Duration
	RetryStormAttempts    int
	TimeoutAttempts       int
	HTTPClient            *http.Client
}

func (c Config) withDefaults() Config {
	if c.BackendURL == "" {
		c.BackendURL = "http://127.0.0.1:9105/backend"
	}
	if c.AttemptTimeout <= 0 {
		c.AttemptTimeout = 500 * time.Millisecond
	}
	if c.TimeoutAttemptTimeout <= 0 {
		c.TimeoutAttemptTimeout = 250 * time.Millisecond
	}
	if c.BackendTimeout <= 0 {
		c.BackendTimeout = 1500 * time.Millisecond
	}
	if c.RetryStormAttempts <= 0 {
		c.RetryStormAttempts = 4
	}
	if c.TimeoutAttempts <= 0 {
		c.TimeoutAttempts = 1
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{}
	}
	return c
}

type Server struct {
	cfg    Config
	mode   atomic.Value // stores Mode
	client *http.Client

	registry  *prometheus.Registry
	requests  *prometheus.CounterVec
	durations *prometheus.HistogramVec
	retries   *prometheus.CounterVec
	mux       *http.ServeMux
}

func New(cfg Config) *Server {
	cfg = cfg.withDefaults()
	s := &Server{
		cfg:      cfg,
		client:   cfg.HTTPClient,
		registry: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_http_requests_total",
			Help: "HTTP requests handled by the fault-injection service, by route and status code.",
		}, []string{"route", "code"}),
		durations: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "edap_http_request_duration_seconds",
			Help:    "HTTP request duration of the fault-injection service, by route.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "edap_http_upstream_retries_total",
			Help: "Upstream retry attempts made by the gateway route /api.",
		}, []string{"route"}),
	}
	s.mode.Store(ModeOK)
	s.registry.MustRegister(s.requests, s.durations, s.retries)
	// Pre-create the series that dashboards/alerts query so the metric families
	// exist with zero values even before the first fault request.
	for _, code := range []string{"200", "500", "502", "504"} {
		s.requests.WithLabelValues("/api", code)
	}
	for _, code := range []string{"200", "499", "500"} {
		s.requests.WithLabelValues("/backend", code)
	}
	s.retries.WithLabelValues("/api")
	s.durations.WithLabelValues("/api")
	s.durations.WithLabelValues("/backend")
	s.mux = s.buildMux()
	return s
}

// Registry exposes the service's Prometheus registry for tests and custom
// servers. The /metrics route already serves it.
func (s *Server) Registry() *prometheus.Registry { return s.registry }

func (s *Server) Mode() Mode {
	if value, ok := s.mode.Load().(Mode); ok && value != "" {
		return value
	}
	return ModeOK
}

func (s *Server) SetMode(mode Mode) {
	s.mode.Store(mode)
}

func (s *Server) buildMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeText(w, http.StatusOK, "ok\n")
	})
	mux.HandleFunc("GET /admin/mode", s.handleAdminMode)
	mux.HandleFunc("POST /admin/mode", s.handleAdminMode)
	mux.Handle("/metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/api", s.handleAPI)
	mux.HandleFunc("/backend", s.handleBackend)
	return mux
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) handleAdminMode(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, map[string]string{"mode": string(s.Mode())})
		return
	}
	raw := strings.TrimSpace(r.URL.Query().Get("mode"))
	if raw == "" {
		body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "cannot read body"})
			return
		}
		trimmed := strings.TrimSpace(string(body))
		if strings.HasPrefix(trimmed, "{") {
			var payload struct {
				Mode string `json:"mode"`
			}
			if err := json.Unmarshal(body, &payload); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
				return
			}
			raw = payload.Mode
		} else {
			raw = trimmed
		}
	}
	mode, err := ParseMode(raw)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.SetMode(mode)
	writeJSON(w, http.StatusOK, map[string]string{"mode": string(mode)})
}

func (s *Server) handleBackend(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	mode := s.Mode()
	code := http.StatusOK
	switch mode {
	case ModeTimeout:
		timer := time.NewTimer(s.cfg.BackendTimeout)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			// The gateway cancelled after its per-attempt timeout. Record the
			// server-side view (499) but there is no client left to answer.
			s.observe("/backend", 499, time.Since(start))
			return
		case <-timer.C:
			writeText(w, http.StatusOK, "backend slow success\n")
		}
	case ModeRetryStorm:
		code = http.StatusInternalServerError
		writeText(w, code, "backend failure\n")
	default:
		writeText(w, http.StatusOK, "ok\n")
	}
	s.observe("/backend", code, time.Since(start))
}

func (s *Server) handleAPI(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	mode := s.Mode()
	attempts := 1
	attemptTimeout := s.cfg.AttemptTimeout
	switch mode {
	case ModeTimeout:
		attempts = s.cfg.TimeoutAttempts
		attemptTimeout = s.cfg.TimeoutAttemptTimeout
	case ModeRetryStorm:
		attempts = s.cfg.RetryStormAttempts
	}

	finalCode := http.StatusBadGateway
	lastAttempt := attempts
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			s.retries.WithLabelValues("/api").Inc()
		}
		code, err := s.callBackend(r.Context(), attemptTimeout)
		if err == nil && code >= 200 && code < 300 {
			s.observe("/api", http.StatusOK, time.Since(start))
			writeText(w, http.StatusOK, "ok\n")
			return
		}
		switch {
		case err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)):
			finalCode = http.StatusGatewayTimeout
			lastAttempt = attempt + 1
		case err != nil:
			finalCode = http.StatusBadGateway
			lastAttempt = attempt + 1
		case code >= 500 && code < 600:
			finalCode = code
			lastAttempt = attempt + 1
		default:
			finalCode = http.StatusBadGateway
			lastAttempt = attempt + 1
		}
	}
	s.observe("/api", finalCode, time.Since(start))
	writeText(w, finalCode, fmt.Sprintf("upstream failure after %d attempt(s)\n", lastAttempt))
}

func (s *Server) callBackend(parent context.Context, timeout time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.BackendURL, nil)
	if err != nil {
		return 0, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	return resp.StatusCode, nil
}

func (s *Server) observe(route string, code int, duration time.Duration) {
	s.requests.WithLabelValues(route, strconv.Itoa(code)).Inc()
	s.durations.WithLabelValues(route).Observe(duration.Seconds())
}

func writeText(w http.ResponseWriter, code int, body string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}
