// fault-http is the minimal HTTP 5xx fault-injection service.
//
//	/api       gateway route: calls /backend with a timeout (mode=timeout) or
//	           immediate retries (mode=retry_storm)
//	/backend   simulated upstream: OK, slow (1.5s), or 500
//	/admin/mode POST ?mode=ok|timeout|retry_storm (or JSON {"mode": "..."})
//	/metrics   Prometheus metrics for edap_http_requests_total,
//	           edap_http_request_duration_seconds, edap_http_upstream_retries_total
package main

import (
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/faulthttp"
)

func main() {
	addr := envString("FAULT_HTTP_ADDR", ":9105")
	backendURL := envString("FAULT_BACKEND_URL", "http://127.0.0.1:9105/backend")
	server := faulthttp.New(faulthttp.Config{
		BackendURL:            backendURL,
		AttemptTimeout:        envDuration("FAULT_ATTEMPT_TIMEOUT", 500*time.Millisecond),
		TimeoutAttemptTimeout: envDuration("FAULT_TIMEOUT_ATTEMPT_TIMEOUT", 250*time.Millisecond),
		BackendTimeout:        envDuration("FAULT_BACKEND_TIMEOUT", 1500*time.Millisecond),
		RetryStormAttempts:    envInt("FAULT_RETRY_STORM_ATTEMPTS", 4),
		TimeoutAttempts:       envInt("FAULT_TIMEOUT_ATTEMPTS", 1),
	})
	mode, err := faulthttp.ParseMode(envString("FAULT_MODE", "ok"))
	if err != nil {
		slog.Error("invalid FAULT_MODE", "error", err)
		os.Exit(1)
	}
	server.SetMode(mode)

	httpServer := &http.Server{
		Addr:              addr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	slog.Info("fault-http started", "addr", addr, "backend", backendURL, "mode", string(mode))
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("fault-http stopped", "error", err)
		os.Exit(1)
	}
}

func envString(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if value := os.Getenv(name); value != "" {
		if parsed, err := time.ParseDuration(value); err == nil {
			return parsed
		}
	}
	return fallback
}

func envInt(name string, fallback int) int {
	if value := os.Getenv(name); value != "" {
		if parsed, err := strconv.Atoi(value); err == nil {
			return parsed
		}
	}
	return fallback
}
