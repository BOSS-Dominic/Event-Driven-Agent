package faulthttp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func newTestServer(t *testing.T, cfg Config) (*Server, *httptest.Server, *int32) {
	t.Helper()
	var backendCalls int32
	var srv *Server
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&backendCalls, 1)
		switch srv.Mode() {
		case ModeTimeout:
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		case ModeRetryStorm:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	t.Cleanup(backend.Close)
	cfg.BackendURL = backend.URL
	srv = New(cfg)
	frontend := httptest.NewServer(srv.Handler())
	t.Cleanup(frontend.Close)
	return srv, frontend, &backendCalls
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestOKMode(t *testing.T) {
	srv, frontend, backendCalls := newTestServer(t, Config{})
	if code, _ := get(t, frontend.URL+"/api"); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if got := atomic.LoadInt32(backendCalls); got != 1 {
		t.Fatalf("backend calls = %d, want 1", got)
	}
	if got := testutil.ToFloat64(srv.retries.WithLabelValues("/api")); got != 0 {
		t.Fatalf("retries = %v, want 0", got)
	}
	if got := testutil.ToFloat64(srv.requests.WithLabelValues("/api", "200")); got != 1 {
		t.Fatalf("api 200 counter = %v, want 1", got)
	}
}

func TestTimeoutModeReturns504WithoutRetry(t *testing.T) {
	srv, frontend, backendCalls := newTestServer(t, Config{
		AttemptTimeout:        30 * time.Millisecond,
		TimeoutAttemptTimeout: 30 * time.Millisecond,
		BackendTimeout:        500 * time.Millisecond,
		TimeoutAttempts:       1,
	})
	srv.SetMode(ModeTimeout)
	if code, _ := get(t, frontend.URL+"/api"); code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", code)
	}
	if got := atomic.LoadInt32(backendCalls); got != 1 {
		t.Fatalf("backend calls = %d, want 1", got)
	}
	if got := testutil.ToFloat64(srv.retries.WithLabelValues("/api")); got != 0 {
		t.Fatalf("retries = %v, want 0", got)
	}
	if got := testutil.ToFloat64(srv.requests.WithLabelValues("/api", "504")); got != 1 {
		t.Fatalf("api 504 counter = %v, want 1", got)
	}
}

func TestRetryStormReturns500AndCountsRetries(t *testing.T) {
	srv, frontend, backendCalls := newTestServer(t, Config{
		RetryStormAttempts: 4,
		AttemptTimeout:     100 * time.Millisecond,
	})
	srv.SetMode(ModeRetryStorm)
	if code, _ := get(t, frontend.URL+"/api"); code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", code)
	}
	if got := atomic.LoadInt32(backendCalls); got != 4 {
		t.Fatalf("backend calls = %d, want 4", got)
	}
	if got := testutil.ToFloat64(srv.retries.WithLabelValues("/api")); got != 3 {
		t.Fatalf("retries = %v, want 3", got)
	}
	if got := testutil.ToFloat64(srv.requests.WithLabelValues("/api", "500")); got != 1 {
		t.Fatalf("api 500 counter = %v, want 1", got)
	}
}

func TestAdminModeEndpoint(t *testing.T) {
	srv, frontend, _ := newTestServer(t, Config{})
	if code, body := get(t, frontend.URL+"/admin/mode"); code != http.StatusOK || !strings.Contains(body, `"ok"`) {
		t.Fatalf("GET admin/mode = %d %s", code, body)
	}
	resp, err := http.Post(frontend.URL+"/admin/mode?mode=retry_storm", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST admin/mode: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST admin/mode status = %d", resp.StatusCode)
	}
	if srv.Mode() != ModeRetryStorm {
		t.Fatalf("mode = %q, want retry_storm", srv.Mode())
	}
	resp, err = http.Post(frontend.URL+"/admin/mode", "application/json", strings.NewReader(`{"mode":"timeout"}`))
	if err != nil {
		t.Fatalf("POST JSON admin/mode: %v", err)
	}
	_ = resp.Body.Close()
	if srv.Mode() != ModeTimeout {
		t.Fatalf("mode = %q, want timeout", srv.Mode())
	}
	resp, err = http.Post(frontend.URL+"/admin/mode?mode=bogus", "text/plain", nil)
	if err != nil {
		t.Fatalf("POST invalid admin/mode: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid mode status = %d, want 400", resp.StatusCode)
	}
}

func TestMetricsEndpointExposesFaultMetrics(t *testing.T) {
	_, frontend, _ := newTestServer(t, Config{})
	if code, _ := get(t, frontend.URL+"/api"); code != http.StatusOK {
		t.Fatalf("api status = %d", code)
	}
	code, body := get(t, frontend.URL+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("metrics status = %d", code)
	}
	for _, name := range []string{
		"edap_http_requests_total",
		"edap_http_request_duration_seconds",
		"edap_http_upstream_retries_total",
	} {
		if !strings.Contains(body, name) {
			t.Errorf("metrics missing %s", name)
		}
	}
}
