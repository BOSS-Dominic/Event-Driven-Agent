package toolservice

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
	"github.com/BOSS-Dominic/Event-Driven-Agent/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestService(k8s kubernetes.Interface, promURL string, namespaces ...string) *Service {
	return New(Config{
		PrometheusURL:     promURL,
		AllowedNamespaces: namespaces,
		RequestTimeout:    2 * time.Second,
	}, k8s, discardLogger())
}

func TestDescribePod(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pending-cpu",
			Namespace: "faults",
			Labels:    map[string]string{"app": "pending-cpu"},
		},
		Spec: corev1.PodSpec{NodeName: "aiops-worker"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: "Unschedulable", Message: "0/2 nodes are available: 1 Insufficient cpu",
			}},
			ContainerStatuses: []corev1.ContainerStatus{{Name: "app", Ready: false, RestartCount: 2}},
		},
	}
	event := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "pending-cpu.1", Namespace: "faults"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "pending-cpu", Namespace: "faults"},
		Type:           "Warning",
		Reason:         "FailedScheduling",
		Message:        "0/2 nodes are available: 1 Insufficient cpu, 2 node(s) didn't match node selector",
		Count:          3,
		LastTimestamp:  metav1.Now(),
	}
	client := fake.NewSimpleClientset(pod, event)
	svc := newTestService(client, "", "faults")

	resp, err := svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "pod", Namespace: "faults", Name: "pending-cpu",
	})
	if err != nil {
		t.Fatalf("DescribeKubernetes: %v", err)
	}
	if !strings.Contains(resp.Summary, "phase=Pending") {
		t.Errorf("summary missing phase: %q", resp.Summary)
	}
	if !strings.Contains(resp.Summary, "reason=Unschedulable") {
		t.Errorf("summary missing reason: %q", resp.Summary)
	}
	if !strings.Contains(resp.Summary, "restarts=2") {
		t.Errorf("summary missing container restart count: %q", resp.Summary)
	}

	var details podDetails
	if err := json.Unmarshal([]byte(resp.DetailsJson), &details); err != nil {
		t.Fatalf("decode details: %v", err)
	}
	if details.Phase != "Pending" || details.NodeName != "aiops-worker" {
		t.Errorf("unexpected pod details: %+v", details)
	}
	if len(details.Conditions) != 1 || details.Conditions[0].Reason != "Unschedulable" {
		t.Errorf("conditions not preserved: %+v", details.Conditions)
	}

	if len(resp.Events) != 1 {
		t.Fatalf("events = %d, want 1", len(resp.Events))
	}
	ev := resp.Events[0]
	if ev.Reason != "FailedScheduling" || ev.Count != 3 || !strings.Contains(ev.Message, "Insufficient cpu") {
		t.Errorf("unexpected event: %+v", ev)
	}
	if ev.InvolvedObject != "Pod/pending-cpu" {
		t.Errorf("involved object = %q", ev.InvolvedObject)
	}
}

func TestDescribeKubernetesNamespaceAllowlist(t *testing.T) {
	client := fake.NewSimpleClientset()
	svc := newTestService(client, "", "faults")

	_, err := svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "pod", Namespace: "default", Name: "anything",
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied (err=%v)", status.Code(err), err)
	}

	_, err = svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "secret", Namespace: "faults", Name: "anything",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unsupported kind code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}

	_, err = svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "pod", Namespace: "faults",
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing name code = %v, want InvalidArgument", status.Code(err))
	}
}

func TestDescribePVCAndNode(t *testing.T) {
	storageClass := "no-such-storageclass"
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-pending-no-class", Namespace: "faults"},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &storageClass,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimPending,
			Conditions: []corev1.PersistentVolumeClaimCondition{{
				Type: corev1.PersistentVolumeClaimResizing, Status: corev1.ConditionFalse,
				Reason: "ProvisioningFailed", Message: "storageclass.storage.k8s.io \"no-such-storageclass\" not found",
			}},
		},
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "aiops-worker"},
		Spec:       corev1.NodeSpec{Unschedulable: true},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse, Reason: "KubeletNotReady"}},
			Capacity:   corev1.ResourceList{corev1.ResourceCPU: mustQuantity("4"), corev1.ResourceMemory: mustQuantity("8Gi")},
		},
	}
	client := fake.NewSimpleClientset(pvc, node)
	svc := newTestService(client, "", "faults")

	pvcResp, err := svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "pvc", Namespace: "faults", Name: "pvc-pending-no-class",
	})
	if err != nil {
		t.Fatalf("DescribeKubernetes pvc: %v", err)
	}
	if !strings.Contains(pvcResp.Summary, "phase=Pending") || !strings.Contains(pvcResp.Summary, "no-such-storageclass") {
		t.Errorf("unexpected pvc summary: %q", pvcResp.Summary)
	}

	nodeResp, err := svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "node", Name: "aiops-worker",
	})
	if err != nil {
		t.Fatalf("DescribeKubernetes node: %v", err)
	}
	if !strings.Contains(nodeResp.Summary, "ready=False") || !strings.Contains(nodeResp.Summary, "unschedulable=true") {
		t.Errorf("unexpected node summary: %q", nodeResp.Summary)
	}
}

func TestDescribeKubernetesNotFound(t *testing.T) {
	svc := newTestService(fake.NewSimpleClientset(), "", "faults")
	_, err := svc.DescribeKubernetes(context.Background(), &toolsv1.DescribeKubernetesRequest{
		Kind: "pod", Namespace: "faults", Name: "missing",
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
}

func TestListKubernetesEventsFiltersObject(t *testing.T) {
	podEvent := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "pod-event", Namespace: "faults"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "pod-a", Namespace: "faults"},
		Message:        "pod-a pending", LastTimestamp: metav1.Now(), Count: 2, Type: "Warning", Reason: "FailedScheduling",
	}
	otherEvent := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "other-event", Namespace: "faults"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "pod-b", Namespace: "faults"},
		Message:        "pod-b failed", LastTimestamp: metav1.Now(), Count: 1,
	}
	client := fake.NewSimpleClientset(podEvent, otherEvent)
	svc := newTestService(client, "", "faults")

	resp, err := svc.ListKubernetesEvents(context.Background(), &toolsv1.ListKubernetesEventsRequest{
		Namespace: "faults", Kind: "Pod", Name: "pod-a",
	})
	if err != nil {
		t.Fatalf("ListKubernetesEvents: %v", err)
	}
	if len(resp.Events) != 1 || resp.Events[0].Message != "pod-a pending" {
		t.Fatalf("unexpected events: %+v", resp.Events)
	}

	_, err = svc.ListKubernetesEvents(context.Background(), &toolsv1.ListKubernetesEventsRequest{Namespace: ""})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty namespace code = %v, want InvalidArgument", status.Code(err))
	}
}

func TestCalculateCapacity(t *testing.T) {
	svc := newTestService(fake.NewSimpleClientset(), "", "faults")
	ctx := context.Background()

	resp, err := svc.CalculateCapacity(ctx, &toolsv1.CalculateCapacityRequest{
		TargetQps: 100, TokensPerRequest: 1000, PerReplicaTokensPerSecond: 5000,
		HeadroomPercent: 20, CurrentReplicas: 10,
	})
	if err != nil {
		t.Fatalf("CalculateCapacity: %v", err)
	}
	if resp.RecommendedReplicas != 24 {
		t.Errorf("recommended replicas = %d, want 24", resp.RecommendedReplicas)
	}
	if resp.RequiredTokensPerSecond != 100000 {
		t.Errorf("required tokens/s = %v, want 100000", resp.RequiredTokensPerSecond)
	}
	if !strings.Contains(resp.Explanation, "24 replica") || !strings.Contains(resp.Explanation, "scale up") {
		t.Errorf("unexpected explanation: %q", resp.Explanation)
	}

	kvResp, err := svc.CalculateCapacity(ctx, &toolsv1.CalculateCapacityRequest{
		TargetQps: 10, TokensPerRequest: 100, PerReplicaTokensPerSecond: 1000,
		KvCacheGbNeeded: 100, KvCacheGbPerReplica: 30,
	})
	if err != nil {
		t.Fatalf("CalculateCapacity kv: %v", err)
	}
	if kvResp.RecommendedReplicas != 4 {
		t.Errorf("kv-constrained replicas = %d, want 4", kvResp.RecommendedReplicas)
	}

	for name, req := range map[string]*toolsv1.CalculateCapacityRequest{
		"zero qps":          {TokensPerRequest: 10, PerReplicaTokensPerSecond: 10},
		"zero tokens":       {TargetQps: 1, PerReplicaTokensPerSecond: 10},
		"zero per-replica":  {TargetQps: 1, TokensPerRequest: 10},
		"negative headroom": {TargetQps: 1, TokensPerRequest: 10, PerReplicaTokensPerSecond: 10, HeadroomPercent: -1},
		"kv without size":   {TargetQps: 1, TokensPerRequest: 10, PerReplicaTokensPerSecond: 10, KvCacheGbNeeded: 1},
	} {
		if _, err := svc.CalculateCapacity(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: code = %v, want InvalidArgument", name, status.Code(err))
		}
	}
}

func TestQueryPrometheusVector(t *testing.T) {
	var gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		gotQuery = r.URL.Query().Get("query")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up","pod":"p1"},"value":[1700000000,"1"]}]}}`))
	}))
	defer server.Close()

	svc := newTestService(nil, server.URL, "faults")
	resp, err := svc.QueryPrometheus(context.Background(), &toolsv1.QueryPrometheusRequest{Query: "up"})
	if err != nil {
		t.Fatalf("QueryPrometheus: %v", err)
	}
	if gotQuery != "up" {
		t.Errorf("query = %q, want up", gotQuery)
	}
	if resp.ResultType != "vector" || len(resp.Samples) != 1 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	sample := resp.Samples[0]
	if sample.Labels["pod"] != "p1" || sample.Value != 1 || sample.TimestampMs != 1700000000000 {
		t.Errorf("unexpected sample: %+v", sample)
	}
	if !strings.Contains(resp.RawJson, "p1") {
		t.Errorf("raw_json lost data: %q", resp.RawJson)
	}
}

func TestQueryPrometheusErrors(t *testing.T) {
	svc := newTestService(nil, "http://127.0.0.1:1", "faults")
	if _, err := svc.QueryPrometheus(context.Background(), &toolsv1.QueryPrometheusRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("empty query code = %v, want InvalidArgument", status.Code(err))
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	svc = newTestService(nil, server.URL, "faults")
	_, err := svc.QueryPrometheus(context.Background(), &toolsv1.QueryPrometheusRequest{Query: "up"})
	if status.Code(err) != codes.Unavailable {
		t.Errorf("upstream error code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
}

func TestInterceptorAuthAndRateLimit(t *testing.T) {
	m := metrics.New()
	handlerCalls := 0
	handler := func(ctx context.Context, req any) (any, error) {
		handlerCalls++
		return "ok", nil
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/edap.tools.v1.ToolService/CalculateCapacity"}
	req := &toolsv1.CalculateCapacityRequest{TargetQps: 1}

	authInterceptor := UnaryServerInterceptor(InterceptorConfig{
		APIKey: "secret", Logger: discardLogger(), Metrics: m,
	})

	if _, err := authInterceptor(context.Background(), req, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing key code = %v, want Unauthenticated", status.Code(err))
	}

	wrongCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("x-api-key", "wrong"))
	if _, err := authInterceptor(wrongCtx, req, info, handler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong key code = %v, want Unauthenticated", status.Code(err))
	}

	goodCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer secret"))
	resp, err := authInterceptor(goodCtx, req, info, handler)
	if err != nil || resp != "ok" {
		t.Fatalf("authorized call failed: resp=%v err=%v", resp, err)
	}
	if handlerCalls != 1 {
		t.Errorf("handler called %d times, want 1", handlerCalls)
	}
	if got := testutil.ToFloat64(m.ToolRequests.WithLabelValues("CalculateCapacity", "Unauthenticated")); got != 2 {
		t.Errorf("unauthenticated metric = %v, want 2", got)
	}
	if got := testutil.ToFloat64(m.ToolRequests.WithLabelValues("CalculateCapacity", "OK")); got != 1 {
		t.Errorf("ok metric = %v, want 1", got)
	}

	limited := UnaryServerInterceptor(InterceptorConfig{
		Limiter: rate.NewLimiter(1, 1), Logger: discardLogger(), Metrics: m,
	})
	if _, err := limited(context.Background(), req, info, handler); err != nil {
		t.Fatalf("first rate-limited call failed: %v", err)
	}
	if _, err := limited(context.Background(), req, info, handler); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second call code = %v, want ResourceExhausted", status.Code(err))
	}
}

func mustQuantity(s string) resource.Quantity {
	return resource.MustParse(s)
}
