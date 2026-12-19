package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// fakeKube is an in-memory approximation of the slice of the Kubernetes API
// the real backend uses. PatchDeplyment mimics the Deployment controller's
// observable effect: the spec patch is applied, generation increments, and
// (unless noConverge is set) the status and pods converge to the new template.
// It lets the apply/verify/rollback logic be tested deterministically; the
// live acceptance run exercises the real client-go implementation.
type fakeKube struct {
	mu           sync.Mutex
	deployments  map[string]*appsv1.Deployment
	replicasets  map[string][]appsv1.ReplicaSet
	pods         map[string][]corev1.Pod
	patchCalls   int
	patchTypes   []types.PatchType
	failPatch    error
	noConverge   bool
	healthErr    error
	notFound     bool
	lastPatchRaw []byte
}

func newFakeKube() *fakeKube {
	return &fakeKube{
		deployments: map[string]*appsv1.Deployment{},
		replicasets: map[string][]appsv1.ReplicaSet{},
		pods:        map[string][]corev1.Pod{},
	}
}

func kubeKey(namespace, name string) string { return namespace + "/" + name }

func (f *fakeKube) addDeployment(dep *appsv1.Deployment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deployments[kubeKey(dep.Namespace, dep.Name)] = dep.DeepCopy()
}

func (f *fakeKube) addReplicaSet(rs *appsv1.ReplicaSet) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replicasets[rs.Namespace] = append(f.replicasets[rs.Namespace], *rs.DeepCopy())
}

func (f *fakeKube) addPod(pod *corev1.Pod) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pods[pod.Namespace] = append(f.pods[pod.Namespace], *pod.DeepCopy())
}

func (f *fakeKube) GetDeployment(_ context.Context, namespace, name string) (*appsv1.Deployment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	dep, ok := f.deployments[kubeKey(namespace, name)]
	if !ok {
		return nil, fmt.Errorf("deployments.apps %q not found", name)
	}
	return dep.DeepCopy(), nil
}

func (f *fakeKube) PatchDeployment(_ context.Context, namespace, name string, patchType types.PatchType, data []byte) (*appsv1.Deployment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patchCalls++
	f.patchTypes = append(f.patchTypes, patchType)
	f.lastPatchRaw = append([]byte(nil), data...)
	if f.failPatch != nil {
		return nil, f.failPatch
	}
	dep, ok := f.deployments[kubeKey(namespace, name)]
	if !ok {
		return nil, fmt.Errorf("deployments.apps %q not found", name)
	}

	switch patchType {
	case types.MergePatchType:
		var p struct {
			Spec struct {
				Replicas *int32 `json:"replicas"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(data, &p); err != nil {
			return nil, fmt.Errorf("fake merge patch decode: %w", err)
		}
		if p.Spec.Replicas != nil {
			dep.Spec.Replicas = p.Spec.Replicas
		}
	case types.StrategicMergePatchType:
		var p struct {
			Spec struct {
				Template struct {
					Spec struct {
						Containers []struct {
							Name      string `json:"name"`
							Resources struct {
								Requests map[string]string `json:"requests"`
								Limits   map[string]string `json:"limits"`
							} `json:"resources"`
						} `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(data, &p); err != nil {
			return nil, fmt.Errorf("fake strategic patch decode: %w", err)
		}
		for _, pc := range p.Spec.Template.Spec.Containers {
			found := false
			for i := range dep.Spec.Template.Spec.Containers {
				c := &dep.Spec.Template.Spec.Containers[i]
				if c.Name != pc.Name {
					continue
				}
				found = true
				if c.Resources.Requests == nil {
					c.Resources.Requests = corev1.ResourceList{}
				}
				if c.Resources.Limits == nil {
					c.Resources.Limits = corev1.ResourceList{}
				}
				for rn, q := range pc.Resources.Requests {
					c.Resources.Requests[corev1.ResourceName(rn)] = resource.MustParse(q)
				}
				for rn, q := range pc.Resources.Limits {
					c.Resources.Limits[corev1.ResourceName(rn)] = resource.MustParse(q)
				}
			}
			if !found {
				return nil, fmt.Errorf("fake strategic patch: container %q not found", pc.Name)
			}
		}
	case types.JSONPatchType:
		var ops []struct {
			Op    string          `json:"op"`
			Path  string          `json:"path"`
			Value json.RawMessage `json:"value"`
		}
		if err := json.Unmarshal(data, &ops); err != nil {
			return nil, fmt.Errorf("fake json patch decode: %w", err)
		}
		for _, op := range ops {
			if op.Op != "replace" || op.Path != "/spec/template" {
				return nil, fmt.Errorf("fake json patch: unsupported op %s %s", op.Op, op.Path)
			}
			var tmpl corev1.PodTemplateSpec
			if err := json.Unmarshal(op.Value, &tmpl); err != nil {
				return nil, fmt.Errorf("fake json patch template decode: %w", err)
			}
			dep.Spec.Template = tmpl
		}
	default:
		return nil, fmt.Errorf("fake patch: unsupported patch type %q", patchType)
	}

	dep.Generation++
	if !f.noConverge {
		desired := int32(1)
		if dep.Spec.Replicas != nil {
			desired = *dep.Spec.Replicas
		}
		dep.Status = appsv1.DeploymentStatus{
			ObservedGeneration: dep.Generation,
			Replicas:           desired,
			UpdatedReplicas:    desired,
			ReadyReplicas:      desired,
			AvailableReplicas:  desired,
		}
		// Replace this Deployment's pods (pods are tracked per namespace and
		// matched by the Deployment selector).
		kept := make([]corev1.Pod, 0, len(f.pods[namespace]))
		for _, pod := range f.pods[namespace] {
			if dep.Spec.Selector != nil {
				if sel, serr := metav1.LabelSelectorAsSelector(dep.Spec.Selector); serr == nil && sel.Matches(labels.Set(pod.Labels)) {
					continue
				}
			}
			kept = append(kept, pod)
		}
		f.pods[namespace] = append(kept, fakePodsFor(dep, desired)...)
	}
	return dep.DeepCopy(), nil
}

func (f *fakeKube) ListReplicaSets(_ context.Context, namespace string, selector labels.Selector) ([]appsv1.ReplicaSet, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []appsv1.ReplicaSet{}
	for _, rs := range f.replicasets[namespace] {
		if selector.Matches(labels.Set(rs.Labels)) {
			out = append(out, *rs.DeepCopy())
		}
	}
	return out, nil
}

func (f *fakeKube) ListPods(_ context.Context, namespace string, selector labels.Selector) ([]corev1.Pod, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []corev1.Pod{}
	for _, pod := range f.pods[namespace] {
		if selector.Matches(labels.Set(pod.Labels)) {
			out = append(out, *pod.DeepCopy())
		}
	}
	return out, nil
}

func (f *fakeKube) ServerVersion(context.Context) (string, error) {
	if f.healthErr != nil {
		return "", f.healthErr
	}
	return "v1.37.0-fake", nil
}

func fakePodsFor(dep *appsv1.Deployment, desired int32) []corev1.Pod {
	pods := make([]corev1.Pod, 0, desired)
	for i := int32(0); i < desired; i++ {
		labelsCopy := map[string]string{}
		for k, v := range dep.Spec.Template.Labels {
			labelsCopy[k] = v
		}
		pods = append(pods, corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s-pod-%d", dep.Name, i),
				Namespace: dep.Namespace,
				Labels:    labelsCopy,
			},
			Spec: corev1.PodSpec{Containers: append([]corev1.Container(nil), dep.Spec.Template.Spec.Containers...)},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		})
	}
	return pods
}

// --- fixtures ----------------------------------------------------------------

func qty(s string) resource.Quantity { return resource.MustParse(s) }

func resourcesOf(cpuRequest, cpuLimit, memRequest, memLimit string) corev1.ResourceRequirements {
	r := corev1.ResourceRequirements{Requests: corev1.ResourceList{}, Limits: corev1.ResourceList{}}
	if cpuRequest != "" {
		r.Requests[corev1.ResourceCPU] = qty(cpuRequest)
	}
	if cpuLimit != "" {
		r.Limits[corev1.ResourceCPU] = qty(cpuLimit)
	}
	if memRequest != "" {
		r.Requests[corev1.ResourceMemory] = qty(memRequest)
	}
	if memLimit != "" {
		r.Limits[corev1.ResourceMemory] = qty(memLimit)
	}
	return r
}

func seedDeployment(namespace, name, image string, replicas int32, res corev1.ResourceRequirements) *appsv1.Deployment {
	r := replicas
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   namespace,
			Name:        name,
			UID:         types.UID("uid-" + name),
			Generation:  1,
			Annotations: map[string]string{"deployment.kubernetes.io/revision": "1"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &r,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: image, Resources: res}}},
			},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 1, Replicas: r, UpdatedReplicas: r, ReadyReplicas: r, AvailableReplicas: r},
	}
}

func addRevisionRS(f *fakeKube, dep *appsv1.Deployment, revision int, image string, res corev1.ResourceRequirements) *appsv1.ReplicaSet {
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: dep.Namespace,
			Name:      fmt.Sprintf("%s-rev%d", dep.Name, revision),
			Labels:    map[string]string{"app": dep.Name},
			Annotations: map[string]string{
				"deployment.kubernetes.io/revision": fmt.Sprintf("%d", revision),
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       dep.Name,
				UID:        dep.UID,
				Controller: boolPtr(true),
			}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": dep.Name}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": dep.Name, "pod-template-hash": fmt.Sprintf("hash%d", revision)}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: image, Resources: res}}},
			},
		},
	}
	f.addReplicaSet(rs)
	return rs
}

func strPtr(s string) *string { return &s }

func kubeTestAction(actions ...ProposedAction) ActionRecord {
	return ActionRecord{
		ActionID:        "action-kube-test",
		IncidentID:      "incident-kube-test",
		ProposedActions: actions,
		CreatedAt:       time.Date(2026, 12, 19, 14, 0, 0, 0, time.UTC),
		Message:         []byte(`{"created_at":"2026-12-19T13:59:00Z"}`),
	}
}

func patchAction(container, cpuReq, cpuLim string) ProposedAction {
	return ProposedAction{
		Action: "patch pending-cpu resources", Target: "deployment/faults/pending-cpu", Reason: "test",
		Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu",
		Params: &ActionParams{Container: container, CPURequest: cpuReq, CPULimit: cpuLim},
	}
}

func testKubeExec(f *fakeKube, timeout time.Duration) *KubernetesExecutor {
	if timeout <= 0 {
		timeout = 300 * time.Millisecond
	}
	return NewKubernetesExecutor(f, KubernetesConfig{VerifyTimeout: timeout, PollInterval: 10 * time.Millisecond}, discardLogger())
}

// --- tests -------------------------------------------------------------------

func TestKubernetesExecutorScaleVerified(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	exec := testKubeExec(f, 0)
	two := 2
	action := kubeTestAction(ProposedAction{
		Action: "scale scale-test to 2", Operation: OperationScale, Namespace: "faults", Deployment: "scale-test",
		Params: &ActionParams{Replicas: &two},
	})

	res, err := exec.Execute(context.Background(), action)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Simulated || res.ExecutionMode != ExecutionModeKubernetes {
		t.Errorf("Simulated/ExecutionMode = %v/%q", res.Simulated, res.ExecutionMode)
	}
	if res.Verification == nil || !res.Verification.Verified || res.Verification.RollbackNeeded {
		t.Fatalf("Verification = %+v, want verified", res.Verification)
	}
	if len(res.Actions) != 1 || res.Actions[0].Operation != OperationScale || res.Actions[0].Namespace != "faults" || res.Actions[0].Deployment != "scale-test" {
		t.Errorf("steps = %+v", res.Actions)
	}
	if !strings.HasPrefix(res.Actions[0].Result, "verified: ") || !strings.Contains(res.Actions[0].Result, "scaled to 2 replica") {
		t.Errorf("step result = %q", res.Actions[0].Result)
	}
	if f.patchCalls != 1 || f.patchTypes[0] != types.MergePatchType {
		t.Errorf("patch calls/types = %d/%v", f.patchCalls, f.patchTypes)
	}
	dep, _ := f.GetDeployment(context.Background(), "faults", "scale-test")
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 2 {
		t.Errorf("deployment replicas = %v, want 2", dep.Spec.Replicas)
	}
	if got := checkByName(res.Verification.Checks, "pods_running_ready"); got == nil || !got.Passed || !strings.Contains(got.Detail, "2/2") {
		t.Errorf("pods check = %+v, want 2/2 pass", got)
	}
	if !strings.Contains(res.Summary, "applied and verified 1 operation(s)") {
		t.Errorf("summary = %q", res.Summary)
	}
}

func TestKubernetesExecutorScaleToZero(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 2, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	f.pods["faults"] = fakePodsFor(f.deployments["faults/scale-test"], 2)
	exec := testKubeExec(f, 0)
	zero := 0
	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
		Action: "scale to zero", Operation: OperationScale, Namespace: "faults", Deployment: "scale-test", Params: &ActionParams{Replicas: &zero},
	}))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Verification == nil || !res.Verification.Verified {
		t.Fatalf("Verification = %+v, want verified", res.Verification)
	}
	if got := checkByName(res.Verification.Checks, "pods_running_ready"); got == nil || !got.Passed || !strings.Contains(got.Detail, "active pods=0") {
		t.Errorf("pods check = %+v, want active pods=0", got)
	}
}

func TestKubernetesExecutorPatchResourcesVerified(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi")))
	exec := testKubeExec(f, 0)

	res, err := exec.Execute(context.Background(), kubeTestAction(patchAction("app", "2", "2")))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Verification == nil || !res.Verification.Verified {
		t.Fatalf("Verification = %+v, want verified", res.Verification)
	}
	if f.patchCalls != 1 || f.patchTypes[0] != types.StrategicMergePatchType {
		t.Errorf("patch calls/types = %d/%v, want 1/StrategicMergePatch", f.patchCalls, f.patchTypes)
	}
	dep, _ := f.GetDeployment(context.Background(), "faults", "pending-cpu")
	c := dep.Spec.Template.Spec.Containers[0]
	if c.Resources.Requests.Cpu().String() != "2" || c.Resources.Limits.Cpu().String() != "2" {
		t.Errorf("patched resources = %+v", c.Resources)
	}
	if c.Resources.Requests.Memory().String() != "32Mi" {
		t.Errorf("memory request changed unexpectedly: %v", c.Resources.Requests.Memory())
	}
	if got := checkByName(res.Verification.Checks, "pods_running_ready"); got == nil || !got.Passed || !strings.Contains(got.Detail, "pending-cpu-pod-0") {
		t.Errorf("pods check = %+v", got)
	}
	if !strings.Contains(res.Actions[0].Result, "cpu_request=2, cpu_limit=2") {
		t.Errorf("step result = %q", res.Actions[0].Result)
	}
}

func TestKubernetesExecutorPatchWithoutContainerDefaultsToSingleContainer(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi")))
	exec := testKubeExec(f, 0)
	res, err := exec.Execute(context.Background(), kubeTestAction(patchAction("", "1", "1")))
	if err != nil || res.Verification == nil || !res.Verification.Verified {
		t.Fatalf("Execute = %v, verification=%+v", err, res.Verification)
	}
}

func TestKubernetesExecutorPatchRejectsInvalidInputBeforeWrite(t *testing.T) {
	cases := []struct {
		name string
		act  ProposedAction
		want string
	}{
		{
			name: "invalid quantity",
			act:  patchAction("app", "abc", ""),
			want: "is not a valid Kubernetes quantity",
		},
		{
			name: "negative quantity",
			act:  patchAction("app", "-1", ""),
			want: "must not be negative",
		},
		{
			name: "container not found",
			act:  patchAction("sidecar", "1", ""),
			want: "has no container",
		},
		{
			name: "no resource field",
			act: ProposedAction{Operation: OperationPatch, Namespace: "faults", Deployment: "pending-cpu",
				Params: &ActionParams{Container: "app"}},
			want: "requires at least one of",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeKube()
			f.addDeployment(seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi")))
			exec := testKubeExec(f, 0)
			res, err := exec.Execute(context.Background(), kubeTestAction(tc.act))
			if err == nil {
				t.Fatalf("Execute returned nil error, result=%+v", res)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.want)
			}
			if f.patchCalls != 0 {
				t.Errorf("patchCalls = %d, want 0 (no write before validation)", f.patchCalls)
			}
			if res.Verification == nil || res.Verification.Verified || res.Verification.RollbackNeeded {
				t.Errorf("Verification = %+v, want verified=false rollback_needed=false (nothing was written)", res.Verification)
			}
		})
	}
}

func TestKubernetesExecutorRejectsMultipleContainersWithoutName(t *testing.T) {
	f := newFakeKube()
	dep := seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi"))
	dep.Spec.Template.Spec.Containers = append(dep.Spec.Template.Spec.Containers, corev1.Container{Name: "sidecar", Image: "busybox:1.36"})
	f.addDeployment(dep)
	exec := testKubeExec(f, 0)
	_, err := exec.Execute(context.Background(), kubeTestAction(patchAction("", "1", "1")))
	if err == nil || !strings.Contains(err.Error(), "params.container is required") {
		t.Fatalf("error = %v, want container required", err)
	}
	if f.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", f.patchCalls)
	}
}

func TestKubernetesExecutorTextOnlyIsRefused(t *testing.T) {
	f := newFakeKube()
	exec := testKubeExec(f, 0)
	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{Action: "do something manual"}))
	if err == nil || !strings.Contains(err.Error(), "requires at least one structured operation") {
		t.Fatalf("error = %v", err)
	}
	if f.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0", f.patchCalls)
	}
	if res.Verification != nil {
		t.Errorf("Verification = %+v, want nil", res.Verification)
	}
}

func TestKubernetesExecutorSkipsTextOnlyAdvisoryAlongsideStructured(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "pending-cpu", "nginx:1.27-alpine", 1, resourcesOf("100", "100", "32Mi", "32Mi")))
	exec := testKubeExec(f, 0)
	action := kubeTestAction(
		ProposedAction{Action: "advisory only", Target: "pvc/faults/data-pvc"},
		patchAction("app", "2", "2"),
	)
	res, err := exec.Execute(context.Background(), action)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if len(res.Actions) != 2 || !strings.HasPrefix(res.Actions[0].Result, "skipped: text-only") {
		t.Errorf("steps = %+v", res.Actions)
	}
	if res.Verification == nil || !res.Verification.Verified {
		t.Errorf("Verification = %+v", res.Verification)
	}
	if f.patchCalls != 1 {
		t.Errorf("patchCalls = %d, want 1", f.patchCalls)
	}
}

// rollbackFixture seeds a Deployment at revision 2 (bad image) with a healthy
// revision-1 ReplicaSet and a revision-2 ReplicaSet plus an unhealthy
// revision-2 pod, approximating the state of a failed rollout.
func rollbackFixture(t *testing.T) (*fakeKube, *appsv1.Deployment) {
	t.Helper()
	goodRes := resourcesOf("10m", "50m", "16Mi", "32Mi")
	dep := seedDeployment("faults", "rollback-test", "busybox:1.36.99-nonexistent", 1, goodRes)
	dep.Generation = 2
	dep.Annotations["deployment.kubernetes.io/revision"] = "2"
	dep.Status = appsv1.DeploymentStatus{ObservedGeneration: 2, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 0, AvailableReplicas: 1}

	f := newFakeKube()
	// Revision 1: the good template.
	_ = addRevisionRS(f, dep, 1, "busybox:1.36", goodRes)
	// Revision 2: the bad template.
	_ = addRevisionRS(f, dep, 2, "busybox:1.36.99-nonexistent", goodRes)
	f.addDeployment(dep)

	// Current (revision 2) pod is not ready; the old revision-1 pod is healthy.
	f.addPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rollback-test-bad", Namespace: "faults", Labels: map[string]string{"app": "rollback-test"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36.99-nonexistent", Resources: goodRes}}},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	})
	f.addPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rollback-test-good", Namespace: "faults", Labels: map[string]string{"app": "rollback-test"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox:1.36", Resources: goodRes}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}},
	})
	return f, dep
}

func TestKubernetesExecutorRollbackPreviousRevisionVerified(t *testing.T) {
	f, _ := rollbackFixture(t)
	exec := testKubeExec(f, 0)

	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
		Action: "roll back rollback-test", Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test",
		Params: &ActionParams{},
	}))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Verification == nil || !res.Verification.Verified {
		t.Fatalf("Verification = %+v, want verified; checks=%+v", res.Verification, res.Verification.Checks)
	}
	if f.patchCalls != 1 || f.patchTypes[0] != types.JSONPatchType {
		t.Errorf("patch calls/types = %d/%v, want 1/JSONPatch", f.patchCalls, f.patchTypes)
	}
	// The copied template must not carry the controller-owned pod-template-hash.
	if strings.Contains(string(f.lastPatchRaw), "pod-template-hash") {
		t.Errorf("rollback patch leaked pod-template-hash: %s", f.lastPatchRaw)
	}
	dep, _ := f.GetDeployment(context.Background(), "faults", "rollback-test")
	if got := dep.Spec.Template.Spec.Containers[0].Image; got != "busybox:1.36" {
		t.Errorf("restored image = %q, want busybox:1.36", got)
	}
	if got := checkByName(res.Verification.Checks, "rollback_template_restored"); got == nil || !got.Passed || !strings.Contains(got.Detail, "revision 1") {
		t.Errorf("rollback_template_restored check = %+v", got)
	}
	if got := checkByName(res.Verification.Checks, "pods_running_ready"); got == nil || !got.Passed || !strings.Contains(got.Detail, "rollback-test-pod-0") {
		t.Errorf("pods check = %+v", got)
	}
	if !strings.Contains(res.Actions[0].Result, "restored from revision 1") {
		t.Errorf("step result = %q", res.Actions[0].Result)
	}
}

func TestKubernetesExecutorRollbackExplicitToRevision(t *testing.T) {
	f := newFakeKube()
	goodRes := resourcesOf("10m", "50m", "16Mi", "32Mi")
	dep := seedDeployment("faults", "rollback-test", "img-v3", 1, goodRes)
	dep.Generation = 3
	dep.Annotations["deployment.kubernetes.io/revision"] = "3"
	f.addDeployment(dep)
	_ = addRevisionRS(f, dep, 1, "busybox:1.36", goodRes)
	_ = addRevisionRS(f, dep, 2, "img-v2", goodRes)
	_ = addRevisionRS(f, dep, 3, "img-v3", goodRes)
	exec := testKubeExec(f, 0)
	rev1 := 1
	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
		Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test",
		Params: &ActionParams{ToRevision: &rev1},
	}))
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if res.Verification == nil || !res.Verification.Verified {
		t.Fatalf("Verification = %+v", res.Verification)
	}
	got, _ := f.GetDeployment(context.Background(), "faults", "rollback-test")
	if got.Spec.Template.Spec.Containers[0].Image != "busybox:1.36" {
		t.Errorf("restored image = %q, want busybox:1.36 (revision 1, not the immediate previous revision 2)", got.Spec.Template.Spec.Containers[0].Image)
	}
	if got := checkByName(res.Verification.Checks, "rollback_template_restored"); got == nil || !strings.Contains(got.Detail, "revision 1") {
		t.Errorf("rollback check = %+v", got)
	}
}

func TestKubernetesExecutorRollbackErrors(t *testing.T) {
	goodRes := resourcesOf("10m", "50m", "16Mi", "32Mi")

	t.Run("no previous revision", func(t *testing.T) {
		f := newFakeKube()
		dep := seedDeployment("faults", "rollback-test", "img-v1", 1, goodRes)
		dep.Annotations["deployment.kubernetes.io/revision"] = "1"
		f.addDeployment(dep)
		_ = addRevisionRS(f, dep, 1, "img-v1", goodRes)
		exec := testKubeExec(f, 0)
		_, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
			Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test", Params: &ActionParams{},
		}))
		if err == nil || !strings.Contains(err.Error(), "no previous revision") {
			t.Fatalf("error = %v, want no previous revision", err)
		}
		if f.patchCalls != 0 {
			t.Errorf("patchCalls = %d, want 0", f.patchCalls)
		}
	})

	t.Run("revision missing from history", func(t *testing.T) {
		// Current revision 3, history has revisions 1 and 3 only: targeting a
		// revision below current that has no ReplicaSet fails with the
		// available list and performs no write.
		f := newFakeKube()
		goodRes := resourcesOf("10m", "50m", "16Mi", "32Mi")
		dep := seedDeployment("faults", "rollback-test", "img-v3", 1, goodRes)
		dep.Generation = 3
		dep.Annotations["deployment.kubernetes.io/revision"] = "3"
		f.addDeployment(dep)
		_ = addRevisionRS(f, dep, 1, "busybox:1.36", goodRes)
		_ = addRevisionRS(f, dep, 3, "img-v3", goodRes)
		exec := testKubeExec(f, 0)
		rev2 := 2
		_, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
			Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test",
			Params: &ActionParams{ToRevision: &rev2},
		}))
		if err == nil || !strings.Contains(err.Error(), "no replicaset for revision 2") || !strings.Contains(err.Error(), "available revisions") {
			t.Fatalf("error = %v, want missing revision with available list", err)
		}
		if f.patchCalls != 0 {
			t.Errorf("patchCalls = %d, want 0", f.patchCalls)
		}
	})

	t.Run("target is current revision", func(t *testing.T) {
		f, _ := rollbackFixture(t)
		exec := testKubeExec(f, 0)
		rev2 := 2
		_, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
			Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test",
			Params: &ActionParams{ToRevision: &rev2},
		}))
		if err == nil || !strings.Contains(err.Error(), "already at revision 2") {
			t.Fatalf("error = %v, want already at revision", err)
		}
	})

	t.Run("target above current revision", func(t *testing.T) {
		f, _ := rollbackFixture(t)
		exec := testKubeExec(f, 0)
		rev5 := 5
		_, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
			Operation: OperationRollback, Namespace: "faults", Deployment: "rollback-test",
			Params: &ActionParams{ToRevision: &rev5},
		}))
		if err == nil || !strings.Contains(err.Error(), "current revision is 2") {
			t.Fatalf("error = %v, want current revision message", err)
		}
	})
}

func TestKubernetesExecutorVerificationFailureIsExplicit(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "verify-fail-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	f.noConverge = true
	exec := testKubeExec(f, 120*time.Millisecond)
	one := 2
	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
		Operation: OperationScale, Namespace: "faults", Deployment: "verify-fail-test", Params: &ActionParams{Replicas: &one},
	}))
	if err != nil {
		t.Fatalf("Execute returned error %v; a verification failure must be a result (Verified=false), not an execution error", err)
	}
	if res.Verification == nil {
		t.Fatal("Verification = nil, want a failed verification result")
	}
	if res.Verification.Verified || !res.Verification.RollbackNeeded {
		t.Errorf("Verification = %+v, want verified=false rollback_needed=true", res.Verification)
	}
	if res.Verification.DurationMs < 100 {
		t.Errorf("verification duration = %dms, want >= ~120ms (bounded timeout)", res.Verification.DurationMs)
	}
	if !strings.Contains(res.Actions[0].Result, "applied but verification failed") {
		t.Errorf("step result = %q", res.Actions[0].Result)
	}
	if !strings.Contains(res.Summary, "verification failed") || !strings.Contains(res.Summary, "rollback needed") {
		t.Errorf("summary = %q", res.Summary)
	}
	if f.patchCalls != 1 {
		t.Errorf("patchCalls = %d, want 1 (the write itself succeeded)", f.patchCalls)
	}
	// The failing check must be visible in the verification details.
	dep, _ := f.GetDeployment(context.Background(), "faults", "verify-fail-test")
	if dep.Status.UpdatedReplicas == 2 {
		t.Fatal("test setup error: fake converged despite noConverge")
	}
	if got := checkByName(res.Verification.Checks, "deployment_updated_replicas"); got == nil || got.Passed {
		t.Errorf("deployment_updated_replicas check = %+v, want failed", got)
	}
}

func TestKubernetesExecutorApplyErrorAttachesVerification(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	f.failPatch = errors.New("boom from apiserver")
	exec := testKubeExec(f, 0)
	two := 2
	res, err := exec.Execute(context.Background(), kubeTestAction(ProposedAction{
		Operation: OperationScale, Namespace: "faults", Deployment: "scale-test", Params: &ActionParams{Replicas: &two},
	}))
	if err == nil || !strings.Contains(err.Error(), "boom from apiserver") {
		t.Fatalf("error = %v, want boom", err)
	}
	if res.Verification == nil || res.Verification.Verified {
		t.Fatalf("Verification = %+v, want present and not verified", res.Verification)
	}
	if res.Verification.RollbackNeeded {
		t.Errorf("RollbackNeeded = true after a failed write that never mutated; want false")
	}
	if !strings.Contains(res.Actions[0].Result, "failed:") {
		t.Errorf("step result = %q", res.Actions[0].Result)
	}
}

func TestKubernetesExecutorPartialFailureRollbackNeeded(t *testing.T) {
	f := newFakeKube()
	f.addDeployment(seedDeployment("faults", "scale-test", "busybox:1.36", 1, resourcesOf("10m", "50m", "16Mi", "32Mi")))
	exec := testKubeExec(f, 0)
	two := 2
	action := kubeTestAction(
		ProposedAction{Operation: OperationScale, Namespace: "faults", Deployment: "scale-test", Params: &ActionParams{Replicas: &two}},
		ProposedAction{Operation: OperationPatch, Namespace: "faults", Deployment: "scale-test", Params: &ActionParams{Container: "missing", CPURequest: "1"}},
	)
	res, err := exec.Execute(context.Background(), action)
	if err == nil {
		t.Fatal("Execute returned nil error, want failure on second operation")
	}
	if res.Verification == nil || res.Verification.Verified || !res.Verification.RollbackNeeded {
		t.Errorf("Verification = %+v, want verified=false rollback_needed=true (first operation mutated)", res.Verification)
	}
	if len(res.Actions) != 2 || !strings.HasPrefix(res.Actions[0].Result, "verified:") || !strings.Contains(res.Actions[1].Result, "failed:") {
		t.Errorf("steps = %+v", res.Actions)
	}
}

func TestKubernetesExecutorTargetValidation(t *testing.T) {
	f := newFakeKube()
	exec := testKubeExec(f, 0)
	two := 2
	cases := []struct {
		name string
		act  ProposedAction
		want string
	}{
		{"empty namespace", ProposedAction{Operation: OperationScale, Namespace: "", Deployment: "x", Params: &ActionParams{Replicas: &two}}, "namespace is required"},
		{"bad namespace", ProposedAction{Operation: OperationScale, Namespace: "Bad_NS", Deployment: "x", Params: &ActionParams{Replicas: &two}}, "invalid namespace"},
		{"empty deployment", ProposedAction{Operation: OperationScale, Namespace: "faults", Deployment: "", Params: &ActionParams{Replicas: &two}}, "deployment is required"},
		{"bad deployment", ProposedAction{Operation: OperationScale, Namespace: "faults", Deployment: "Bad_Name", Params: &ActionParams{Replicas: &two}}, "invalid deployment"},
		{"unknown operation", ProposedAction{Operation: "delete_deployment", Namespace: "faults", Deployment: "x"}, "unsupported operation"},
		{"missing params", ProposedAction{Operation: OperationScale, Namespace: "faults", Deployment: "x", Params: nil}, "requires params.replicas"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := exec.Execute(context.Background(), kubeTestAction(tc.act))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want substring %q", err, tc.want)
			}
		})
	}
	if f.patchCalls != 0 {
		t.Errorf("patchCalls = %d, want 0 for all validation failures", f.patchCalls)
	}
}

func TestKubernetesExecutorHealthAndMode(t *testing.T) {
	f := newFakeKube()
	exec := testKubeExec(f, 0)
	if exec.ExecutionMode() != ExecutionModeKubernetes {
		t.Errorf("ExecutionMode = %q", exec.ExecutionMode())
	}
	if err := exec.Health(context.Background()); err != nil {
		t.Errorf("Health = %v, want nil", err)
	}
	f.healthErr = errors.New("apiserver unreachable")
	if err := exec.Health(context.Background()); err == nil {
		t.Error("Health = nil, want error when API unreachable")
	}
}

func checkByName(checks []VerificationCheck, name string) *VerificationCheck {
	for i := range checks {
		if checks[i].Name == name {
			return &checks[i]
		}
	}
	return nil
}
