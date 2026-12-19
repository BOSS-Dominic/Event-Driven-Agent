package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Defaults for the Kubernetes backend. They are overridable via
// EXECUTOR_VERIFY_TIMEOUT and EXECUTOR_VERIFY_POLL_INTERVAL.
const (
	DefaultVerifyTimeout      = 60 * time.Second
	DefaultVerifyPollInterval = 250 * time.Millisecond
)

// kubeAPI is the narrow slice of the Kubernetes API the real backend uses. The
// production implementation (clientGoAPI) is client-go; unit tests inject an
// in-memory fake so apply/verify/rollback logic can be tested deterministically
// without a cluster. The live acceptance run exercises the real client-go
// implementation against kind.
type kubeAPI interface {
	GetDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error)
	PatchDeployment(ctx context.Context, namespace, name string, patchType types.PatchType, data []byte) (*appsv1.Deployment, error)
	ListReplicaSets(ctx context.Context, namespace string, selector labels.Selector) ([]appsv1.ReplicaSet, error)
	ListPods(ctx context.Context, namespace string, selector labels.Selector) ([]corev1.Pod, error)
	ServerVersion(ctx context.Context) (string, error)
}

// clientGoAPI adapts a real client-go clientset to kubeAPI.
type clientGoAPI struct {
	client kubernetes.Interface
}

func (c *clientGoAPI) GetDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	return c.client.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (c *clientGoAPI) PatchDeployment(ctx context.Context, namespace, name string, patchType types.PatchType, data []byte) (*appsv1.Deployment, error) {
	return c.client.AppsV1().Deployments(namespace).Patch(ctx, name, patchType, data, metav1.PatchOptions{})
}

func (c *clientGoAPI) ListReplicaSets(ctx context.Context, namespace string, selector labels.Selector) ([]appsv1.ReplicaSet, error) {
	list, err := c.client.AppsV1().ReplicaSets(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (c *clientGoAPI) ListPods(ctx context.Context, namespace string, selector labels.Selector) ([]corev1.Pod, error) {
	list, err := c.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (c *clientGoAPI) ServerVersion(ctx context.Context) (string, error) {
	info, err := c.client.Discovery().ServerVersion()
	if err != nil {
		return "", err
	}
	return info.GitVersion, nil
}

// KubernetesConfig controls the real backend's verification loop and clock.
type KubernetesConfig struct {
	// VerifyTimeout bounds how long verification waits for the Deployment to
	// converge after a write. Default DefaultVerifyTimeout (60s).
	VerifyTimeout time.Duration
	// PollInterval is the delay between verification polls. Default 250ms.
	PollInterval time.Duration
	// Now overrides the clock used for result timestamps in tests.
	Now func() time.Time
	// Sleep overrides the poll wait in tests.
	Sleep func(ctx context.Context, d time.Duration) error
}

// KubernetesExecutor is the opt-in real backend (EXECUTOR_BACKEND=kubernetes).
// It executes exactly three structured operations against apps/v1 Deployments:
//
//	scale_deployment    patch spec.replicas
//	patch_resources     strategic-merge patch of one container's requests/limits
//	rollback_deployment restore the pod template of a previous ReplicaSet revision
//
// Every write is followed by bounded verification. A verification failure is
// returned as a result with Verification.Verified=false and RollbackNeeded=true
// (and no error), so the service persists the action as failed rather than
// executed. The OPA policy is evaluated by the service before Execute is called;
// this type never authorizes a write on its own.
type KubernetesExecutor struct {
	api    kubeAPI
	cfg    KubernetesConfig
	logger *slog.Logger
	now    func() time.Time
	sleep  func(ctx context.Context, d time.Duration) error
}

// NewKubernetesExecutor builds the backend on top of the narrow kubeAPI. The
// production path is NewKubernetesExecutorFromEnv.
func NewKubernetesExecutor(api kubeAPI, cfg KubernetesConfig, logger *slog.Logger) *KubernetesExecutor {
	if cfg.VerifyTimeout <= 0 {
		cfg.VerifyTimeout = DefaultVerifyTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultVerifyPollInterval
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Sleep == nil {
		cfg.Sleep = sleepWithContext
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &KubernetesExecutor{api: api, cfg: cfg, logger: logger, now: cfg.Now, sleep: cfg.Sleep}
}

// NewKubernetesExecutorFromEnv connects to Kubernetes using KUBECONFIG when
// set, otherwise in-cluster service-account credentials, otherwise the default
// kubeconfig loading rules (~/.kube/config). It never logs kubeconfig content.
func NewKubernetesExecutorFromEnv(cfg KubernetesConfig, logger *slog.Logger) (*KubernetesExecutor, error) {
	restCfg, source, err := kubeRESTConfig()
	if err != nil {
		return nil, fmt.Errorf("build Kubernetes client config (%s): %w", source, err)
	}
	// Verification polls a handful of GETs; keep the client burst a bit above
	// the client-go defaults so several operations in one action do not throttle.
	restCfg = rest.CopyConfig(restCfg)
	if restCfg.QPS < 20 {
		restCfg.QPS = 20
	}
	if restCfg.Burst < 40 {
		restCfg.Burst = 40
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes clientset: %w", err)
	}
	if logger != nil {
		logger.Info("kubernetes backend configured", "kubeconfig_source", source)
	}
	return NewKubernetesExecutor(&clientGoAPI{client: client}, cfg, logger), nil
}

// kubeRESTConfig resolves the REST config without leaking credential material.
// The returned source string is safe to log (a path or a mode name).
func kubeRESTConfig() (*rest.Config, string, error) {
	if kubeconfig := strings.TrimSpace(os.Getenv("KUBECONFIG")); kubeconfig != "" {
		cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
		return cfg, "KUBECONFIG", err
	}
	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		if cfg, err := rest.InClusterConfig(); err == nil {
			return cfg, "in-cluster", nil
		}
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).ClientConfig()
	return cfg, "default-kubeconfig", err
}

// ExecutionMode implements ExecutionModeReporter.
func (k *KubernetesExecutor) ExecutionMode() string { return ExecutionModeKubernetes }

// Health implements HealthChecker: it checks that the Kubernetes API answers.
func (k *KubernetesExecutor) Health(ctx context.Context) error {
	_, err := k.api.ServerVersion(ctx)
	return err
}

// appliedOp is what applyOperation did, plus everything verification needs.
type appliedOp struct {
	// desc describes the applied change in one line.
	desc string
	// generation is the Deployment generation produced by the write.
	generation int64
	// desired replicas after the write.
	desired int32
	// expectedTemplate is the pod template pods must match for this operation
	// (the patched Deployment template, or the restored ReplicaSet template).
	expectedTemplate *corev1.PodTemplateSpec
	// checkResources requires matching pods to carry the same requests/limits
	// as expectedTemplate (true for patch_resources and rollback).
	checkResources bool
	// rollbackRevision/targetRS are set for rollback_deployment.
	rollbackRevision int
	rollbackTargetRS string
}

// opOutcome is one operation's apply + verify result.
type opOutcome struct {
	stepResult     string
	checks         []VerificationCheck
	verifyDuration time.Duration
	mutation       bool
	verified       bool
	err            error
}

// Execute applies and verifies every structured operation in action. It mirrors
// the Executor contract: a hard apply error is returned as an error (with the
// partial result and verification details attached), while a verification
// failure returns a result with Verified=false, RollbackNeeded=true and a nil
// error so the service can persist the failed state with the verification.
func (k *KubernetesExecutor) Execute(ctx context.Context, action ActionRecord) (ExecutionResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecutionResult{}, err
	}

	started := k.now().UTC()
	result := ExecutionResult{
		Simulated:     false,
		ExecutionMode: ExecutionModeKubernetes,
		StartedAt:     started,
		Actions:       []SimulatedStep{},
	}

	structuredCount := 0
	for _, p := range action.ProposedActions {
		if p.Structured() {
			structuredCount++
		}
	}
	if structuredCount == 0 {
		return result, errors.New("kubernetes backend requires at least one structured operation (scale_deployment, rollback_deployment or patch_resources); text-only suggestions are simulated only")
	}

	var (
		checks         []VerificationCheck
		verifyDuration time.Duration
		mutation       bool
	)

	for i, proposed := range action.ProposedActions {
		step := SimulatedStep{
			Index:      i,
			Action:     proposed.Action,
			Target:     proposed.Target,
			Reason:     proposed.Reason,
			Operation:  proposed.Operation,
			Namespace:  proposed.Namespace,
			Deployment: proposed.Deployment,
		}
		if !proposed.Structured() {
			step.Result = "skipped: text-only suggestion is not executable by the kubernetes backend"
			result.Actions = append(result.Actions, step)
			continue
		}

		out := k.executeOperation(ctx, action, proposed)
		step.Result = out.stepResult
		result.Actions = append(result.Actions, step)
		checks = append(checks, out.checks...)
		verifyDuration += out.verifyDuration
		if out.mutation {
			mutation = true
		}

		now := k.now().UTC()
		if out.err != nil {
			result.CompletedAt = now
			result.Verification = &VerificationResult{
				Verified:       false,
				RollbackNeeded: mutation,
				Summary:        fmt.Sprintf("execution error before verification completed: %v", out.err),
				Checks:         checks,
				DurationMs:     verifyDuration.Milliseconds(),
				VerifiedAt:     &now,
			}
			result.Summary = fmt.Sprintf("kubernetes execution failed for incident %s: %v", action.IncidentID, out.err)
			return result, out.err
		}
		if !out.verified {
			result.CompletedAt = now
			result.Verification = &VerificationResult{
				Verified:       false,
				RollbackNeeded: true,
				Summary: fmt.Sprintf("verification failed for %s %s/%s; the change was applied but did not converge within %s",
					proposed.Operation, proposed.Namespace, proposed.Deployment, k.cfg.VerifyTimeout),
				Checks:     checks,
				DurationMs: verifyDuration.Milliseconds(),
				VerifiedAt: &now,
			}
			result.Summary = fmt.Sprintf("applied %d operation(s) for incident %s but verification failed; rollback needed",
				structuredCount, action.IncidentID)
			return result, nil
		}
	}

	completed := k.now().UTC()
	result.CompletedAt = completed
	result.Summary = fmt.Sprintf("applied and verified %d operation(s) for incident %s; verification took %dms",
		structuredCount, action.IncidentID, verifyDuration.Milliseconds())
	result.Verification = &VerificationResult{
		Verified:       true,
		RollbackNeeded: false,
		Summary:        fmt.Sprintf("all %d operation(s) verified within %s", structuredCount, k.cfg.VerifyTimeout),
		Checks:         checks,
		DurationMs:     verifyDuration.Milliseconds(),
		VerifiedAt:     &completed,
	}
	return result, nil
}

// executeOperation validates the target, applies one operation and verifies it.
func (k *KubernetesExecutor) executeOperation(ctx context.Context, action ActionRecord, p ProposedAction) opOutcome {
	if err := validateTarget(p.Namespace, p.Deployment); err != nil {
		msg := "invalid target: " + err.Error()
		return opOutcome{stepResult: "failed: " + msg, err: errors.New(msg)}
	}

	var (
		applied *appliedOp
		err     error
	)
	switch p.Operation {
	case OperationScale:
		applied, err = k.applyScale(ctx, p)
	case OperationPatch:
		applied, err = k.applyPatchResources(ctx, p)
	case OperationRollback:
		applied, err = k.applyRollback(ctx, p)
	default:
		// The OPA policy already refuses unknown operations; this is defence in
		// depth in case a caller invokes the backend directly.
		err = fmt.Errorf("unsupported operation %q; allowed operations: %s, %s, %s",
			p.Operation, OperationScale, OperationRollback, OperationPatch)
	}
	if err != nil {
		return opOutcome{stepResult: "failed: " + err.Error(), err: err}
	}

	verified, checks, verifyDuration := k.verifyDeployment(ctx, p.Namespace, p.Deployment, applied)
	if !verified {
		return opOutcome{
			stepResult:     "applied but verification failed: " + applied.desc,
			checks:         checks,
			verifyDuration: verifyDuration,
			mutation:       true,
			verified:       false,
		}
	}
	return opOutcome{
		stepResult:     "verified: " + applied.desc,
		checks:         checks,
		verifyDuration: verifyDuration,
		mutation:       true,
		verified:       true,
	}
}

// applyScale patches spec.replicas using a JSON merge patch.
func (k *KubernetesExecutor) applyScale(ctx context.Context, p ProposedAction) (*appliedOp, error) {
	if p.Params == nil || p.Params.Replicas == nil {
		return nil, errors.New("scale_deployment requires params.replicas")
	}
	desired := *p.Params.Replicas
	if desired < 0 {
		return nil, fmt.Errorf("params.replicas %d must be >= 0", desired)
	}
	if desired > 1_000_000 {
		return nil, fmt.Errorf("params.replicas %d is unreasonably large", desired)
	}
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"replicas": desired}})
	if err != nil {
		return nil, fmt.Errorf("encode scale patch: %w", err)
	}
	patched, err := k.api.PatchDeployment(ctx, p.Namespace, p.Deployment, types.MergePatchType, patch)
	if err != nil {
		return nil, fmt.Errorf("scale deployment %s/%s to %d replicas: %w", p.Namespace, p.Deployment, desired, err)
	}
	replicas := int32(1)
	if patched.Spec.Replicas != nil {
		replicas = *patched.Spec.Replicas
	}
	template := patched.Spec.Template.DeepCopy()
	return &appliedOp{
		desc:             fmt.Sprintf("deployment %s/%s scaled to %d replica(s)", p.Namespace, p.Deployment, replicas),
		generation:       patched.Generation,
		desired:          replicas,
		expectedTemplate: template,
		checkResources:   false,
	}, nil
}

// applyPatchResources validates the quantity strings, resolves the target
// container and applies a strategic-merge patch to that container's
// requests/limits. Kubernetes quantity strings are parsed with
// resource.ParseQuantity before any write.
func (k *KubernetesExecutor) applyPatchResources(ctx context.Context, p ProposedAction) (*appliedOp, error) {
	if p.Params == nil {
		return nil, errors.New("patch_resources requires params with at least one of cpu_request, cpu_limit, memory_request, memory_limit")
	}
	if p.Params.CPURequest == "" && p.Params.CPULimit == "" && p.Params.MemoryRequest == "" && p.Params.MemoryLimit == "" {
		return nil, errors.New("patch_resources requires at least one of cpu_request, cpu_limit, memory_request, memory_limit")
	}

	requests := map[string]string{}
	limits := map[string]string{}
	if p.Params.CPURequest != "" {
		if err := validateQuantity("cpu_request", p.Params.CPURequest); err != nil {
			return nil, err
		}
		requests["cpu"] = p.Params.CPURequest
	}
	if p.Params.CPULimit != "" {
		if err := validateQuantity("cpu_limit", p.Params.CPULimit); err != nil {
			return nil, err
		}
		limits["cpu"] = p.Params.CPULimit
	}
	if p.Params.MemoryRequest != "" {
		if err := validateQuantity("memory_request", p.Params.MemoryRequest); err != nil {
			return nil, err
		}
		requests["memory"] = p.Params.MemoryRequest
	}
	if p.Params.MemoryLimit != "" {
		if err := validateQuantity("memory_limit", p.Params.MemoryLimit); err != nil {
			return nil, err
		}
		limits["memory"] = p.Params.MemoryLimit
	}

	current, err := k.api.GetDeployment(ctx, p.Namespace, p.Deployment)
	if err != nil {
		return nil, fmt.Errorf("read deployment %s/%s before patch: %w", p.Namespace, p.Deployment, err)
	}
	containerName, err := resolveContainer(current, p.Params.Container)
	if err != nil {
		return nil, err
	}

	resources := map[string]any{}
	if len(requests) > 0 {
		resources["requests"] = requests
	}
	if len(limits) > 0 {
		resources["limits"] = limits
	}
	patchPayload := map[string]any{
		"spec": map[string]any{
			"template": map[string]any{
				"spec": map[string]any{
					"containers": []any{
						map[string]any{
							"name":      containerName,
							"resources": resources,
						},
					},
				},
			},
		},
	}
	patch, err := json.Marshal(patchPayload)
	if err != nil {
		return nil, fmt.Errorf("encode resources patch: %w", err)
	}
	patched, err := k.api.PatchDeployment(ctx, p.Namespace, p.Deployment, types.StrategicMergePatchType, patch)
	if err != nil {
		return nil, fmt.Errorf("patch resources of deployment %s/%s container %q: %w", p.Namespace, p.Deployment, containerName, err)
	}
	replicas := int32(1)
	if patched.Spec.Replicas != nil {
		replicas = *patched.Spec.Replicas
	}
	template := patched.Spec.Template.DeepCopy()
	change := describeResourcePatch(containerName, p.Params)
	return &appliedOp{
		desc:             fmt.Sprintf("deployment %s/%s container %q resources patched (%s)", p.Namespace, p.Deployment, containerName, change),
		generation:       patched.Generation,
		desired:          replicas,
		expectedTemplate: template,
		checkResources:   true,
	}, nil
}

// applyRollback restores the pod template of a previous ReplicaSet revision.
// With to_revision unset it targets current-1; with to_revision set it targets
// that exact revision. The target ReplicaSet is located through the
// deployment.kubernetes.io/revision annotation and must be controlled by the
// Deployment. The pod-template-hash label is stripped from the copied template
// so the Deployment controller assigns the new revision/hash itself.
//
// Note: Kubernetes removed the apps/v1 Deployment rollback subresource, so
// rollout-undo semantics are implemented by copying the old ReplicaSet's pod
// template into the Deployment (the same mechanism kubectl rollout undo uses).
func (k *KubernetesExecutor) applyRollback(ctx context.Context, p ProposedAction) (*appliedOp, error) {
	var toRevision *int
	if p.Params != nil {
		toRevision = p.Params.ToRevision
	}
	if toRevision != nil && *toRevision < 1 {
		return nil, fmt.Errorf("params.to_revision %d must be >= 1", *toRevision)
	}

	current, err := k.api.GetDeployment(ctx, p.Namespace, p.Deployment)
	if err != nil {
		return nil, fmt.Errorf("read deployment %s/%s before rollback: %w", p.Namespace, p.Deployment, err)
	}
	selector, err := metav1.LabelSelectorAsSelector(current.Spec.Selector)
	if err != nil {
		return nil, fmt.Errorf("deployment %s/%s has an invalid selector: %w", p.Namespace, p.Deployment, err)
	}
	rsList, err := k.api.ListReplicaSets(ctx, p.Namespace, selector)
	if err != nil {
		return nil, fmt.Errorf("list replicasets of deployment %s/%s: %w", p.Namespace, p.Deployment, err)
	}

	byRevision := map[int]*appsv1.ReplicaSet{}
	maxRevision := 0
	for i := range rsList {
		rs := &rsList[i]
		if !metav1.IsControlledBy(rs, current) {
			continue
		}
		rev, ok := revisionOf(rs)
		if !ok {
			continue
		}
		byRevision[rev] = rs
		if rev > maxRevision {
			maxRevision = rev
		}
	}

	currentRevision, ok := revisionOf(current)
	if !ok {
		currentRevision = maxRevision
	}
	if currentRevision == 0 {
		return nil, fmt.Errorf("deployment %s/%s has no rollout history (no revision annotation on the deployment or its replicasets)", p.Namespace, p.Deployment)
	}

	target := currentRevision - 1
	if toRevision != nil {
		target = *toRevision
		if target == currentRevision {
			return nil, fmt.Errorf("deployment %s/%s is already at revision %d", p.Namespace, p.Deployment, target)
		}
		if target > currentRevision {
			return nil, fmt.Errorf("cannot roll back deployment %s/%s to revision %d: current revision is %d", p.Namespace, p.Deployment, target, currentRevision)
		}
	}
	if target < 1 {
		return nil, fmt.Errorf("deployment %s/%s has no previous revision to roll back to (current revision %d)", p.Namespace, p.Deployment, currentRevision)
	}
	targetRS, found := byRevision[target]
	if !found {
		available := make([]int, 0, len(byRevision))
		for rev := range byRevision {
			available = append(available, rev)
		}
		sort.Ints(available)
		return nil, fmt.Errorf("deployment %s/%s has no replicaset for revision %d (available revisions: %v)", p.Namespace, p.Deployment, target, available)
	}

	template := cleanRollbackTemplate(targetRS)
	patchPayload := []map[string]any{
		{"op": "replace", "path": "/spec/template", "value": template},
	}
	patch, err := json.Marshal(patchPayload)
	if err != nil {
		return nil, fmt.Errorf("encode rollback patch: %w", err)
	}
	patched, err := k.api.PatchDeployment(ctx, p.Namespace, p.Deployment, types.JSONPatchType, patch)
	if err != nil {
		return nil, fmt.Errorf("roll back deployment %s/%s to revision %d: %w", p.Namespace, p.Deployment, target, err)
	}
	replicas := int32(1)
	if patched.Spec.Replicas != nil {
		replicas = *patched.Spec.Replicas
	}
	restored := patched.Spec.Template.DeepCopy()
	return &appliedOp{
		desc: fmt.Sprintf("deployment %s/%s pod template restored from revision %d (replicaset %s); previous current revision was %d",
			p.Namespace, p.Deployment, target, targetRS.Name, currentRevision),
		generation:       patched.Generation,
		desired:          replicas,
		expectedTemplate: restored,
		checkResources:   true,
		rollbackRevision: target,
		rollbackTargetRS: targetRS.Name,
	}, nil
}

// verifyDeployment polls until the Deployment converges or VerifyTimeout
// elapses. It returns (verified, checks, error): an error means verification
// could not be carried out at all; a timeout is a verification failure
// (verified=false, nil error).
func (k *KubernetesExecutor) verifyDeployment(ctx context.Context, namespace, deployment string, applied *appliedOp) (bool, []VerificationCheck, time.Duration) {
	start := time.Now()
	// Verification is bounded by its own timeout and deliberately detached from
	// request cancellation: once a Kubernetes write has happened, we want the
	// verification outcome to be recorded even if the HTTP client disconnects.
	verifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), k.cfg.VerifyTimeout)
	defer cancel()

	var lastChecks []VerificationCheck
	for {
		checks := k.verifyOnce(verifyCtx, namespace, deployment, applied)
		lastChecks = checks
		if checksPass(checks) {
			return true, checks, time.Since(start)
		}
		if err := k.sleep(verifyCtx, k.cfg.PollInterval); err != nil {
			return false, lastChecks, time.Since(start)
		}
	}
}

// verifyOnce performs one verification poll.
func (k *KubernetesExecutor) verifyOnce(ctx context.Context, namespace, deployment string, applied *appliedOp) []VerificationCheck {
	dep, err := k.api.GetDeployment(ctx, namespace, deployment)
	if err != nil {
		return []VerificationCheck{{
			Name:   "deployment_readable",
			Passed: false,
			Detail: fmt.Sprintf("get deployment %s/%s: %v", namespace, deployment, err),
		}}
	}

	checks := make([]VerificationCheck, 0, 6)
	observed := dep.Status.ObservedGeneration >= applied.generation
	checks = append(checks, VerificationCheck{
		Name:   "deployment_observed_generation",
		Passed: observed,
		Detail: fmt.Sprintf("observedGeneration=%d generation=%d", dep.Status.ObservedGeneration, applied.generation),
	})
	updated := dep.Status.UpdatedReplicas == applied.desired
	checks = append(checks, VerificationCheck{
		Name:   "deployment_updated_replicas",
		Passed: updated,
		Detail: fmt.Sprintf("updatedReplicas=%d desired=%d", dep.Status.UpdatedReplicas, applied.desired),
	})
	replicas := dep.Status.Replicas == applied.desired
	checks = append(checks, VerificationCheck{
		Name:   "deployment_replicas",
		Passed: replicas,
		Detail: fmt.Sprintf("replicas=%d desired=%d", dep.Status.Replicas, applied.desired),
	})
	available := dep.Status.AvailableReplicas >= applied.desired
	checks = append(checks, VerificationCheck{
		Name:   "deployment_available_replicas",
		Passed: available,
		Detail: fmt.Sprintf("availableReplicas=%d desired=%d", dep.Status.AvailableReplicas, applied.desired),
	})

	if applied.rollbackRevision > 0 {
		restored := equality.Semantic.DeepEqual(dep.Spec.Template.Spec, applied.expectedTemplate.Spec) &&
			equality.Semantic.DeepEqual(dep.Spec.Template.Labels, applied.expectedTemplate.Labels)
		detail := fmt.Sprintf("template matches revision %d (%s)", applied.rollbackRevision, applied.rollbackTargetRS)
		if !restored {
			detail = fmt.Sprintf("deployment template does not match revision %d (%s)", applied.rollbackRevision, applied.rollbackTargetRS)
		}
		checks = append(checks, VerificationCheck{Name: "rollback_template_restored", Passed: restored, Detail: detail})
	}

	podCheck := k.verifyPods(ctx, dep, applied)
	checks = append(checks, podCheck)
	return checks
}

// verifyPods checks that the Deployment's pods converged: for desired > 0 at
// least `desired` pods are Running+Ready and match the expected template
// (container images always; resources too for patch_resources/rollback); for
// desired == 0 no active pods remain. It never errors: uncertainty is a failed
// check, so verification fails rather than falsely passing.
func (k *KubernetesExecutor) verifyPods(ctx context.Context, dep *appsv1.Deployment, applied *appliedOp) VerificationCheck {
	check := VerificationCheck{Name: "pods_running_ready"}
	selector, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		check.Detail = fmt.Sprintf("invalid deployment selector: %v", err)
		return check
	}
	pods, err := k.api.ListPods(ctx, dep.Namespace, selector)
	if err != nil {
		check.Detail = fmt.Sprintf("list pods: %v", err)
		return check
	}

	if applied.desired == 0 {
		active := 0
		for i := range pods {
			if pods[i].DeletionTimestamp == nil {
				active++
			}
		}
		check.Passed = active == 0
		check.Detail = fmt.Sprintf("active pods=%d desired=0", active)
		return check
	}

	matched := make([]string, 0, len(pods))
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil || !podReady(pod) {
			continue
		}
		if ok, _ := podMatchesTemplate(pod, applied.expectedTemplate, applied.checkResources); ok {
			matched = append(matched, pod.Name)
		}
	}
	sort.Strings(matched)
	check.Passed = int32(len(matched)) >= applied.desired
	check.Detail = fmt.Sprintf("%d/%d matching Running+Ready pod(s): %s", len(matched), applied.desired, strings.Join(matched, ", "))
	return check
}

// podReady reports whether a pod is Running and has Ready=True.
func podReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// podMatchesTemplate checks that a pod's containers match the expected
// template: every expected container must exist with the same image, and when
// checkResources is set the requests/limits must match (quantity values are
// compared with Cmp, not string equality).
func podMatchesTemplate(pod *corev1.Pod, template *corev1.PodTemplateSpec, checkResources bool) (bool, string) {
	if template == nil {
		return false, "no expected template"
	}
	byName := make(map[string]corev1.Container, len(pod.Spec.Containers))
	for _, c := range pod.Spec.Containers {
		byName[c.Name] = c
	}
	for _, want := range template.Spec.Containers {
		got, ok := byName[want.Name]
		if !ok {
			return false, fmt.Sprintf("pod %s lacks container %q", pod.Name, want.Name)
		}
		if got.Image != want.Image {
			return false, fmt.Sprintf("pod %s container %q image %q != %q", pod.Name, want.Name, got.Image, want.Image)
		}
		if checkResources {
			if !resourceListsEqual(got.Resources.Requests, want.Resources.Requests) {
				return false, fmt.Sprintf("pod %s container %q requests %v != %v", pod.Name, want.Name, got.Resources.Requests, want.Resources.Requests)
			}
			if !resourceListsEqual(got.Resources.Limits, want.Resources.Limits) {
				return false, fmt.Sprintf("pod %s container %q limits %v != %v", pod.Name, want.Name, got.Resources.Limits, want.Resources.Limits)
			}
		}
	}
	return true, ""
}

// resourceListsEqual compares two ResourceLists by quantity value. Empty and
// nil lists are equal; a missing key on one side only is not.
func resourceListsEqual(a, b corev1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for name, av := range a {
		bv, ok := b[name]
		if !ok {
			return false
		}
		if av.Cmp(bv) != 0 {
			return false
		}
	}
	return true
}

// checksPass reports whether every check passed and at least one check exists.
func checksPass(checks []VerificationCheck) bool {
	if len(checks) == 0 {
		return false
	}
	for _, c := range checks {
		if !c.Passed {
			return false
		}
	}
	return true
}

// validateTarget enforces the target shape before any API call: the OPA policy
// is the authorization authority, this is input hygiene for the backend.
func validateTarget(namespace, deployment string) error {
	if strings.TrimSpace(namespace) == "" {
		return errors.New("namespace is required")
	}
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return fmt.Errorf("invalid namespace %q: %s", namespace, strings.Join(errs, "; "))
	}
	if strings.TrimSpace(deployment) == "" {
		return errors.New("deployment is required")
	}
	if errs := validation.IsDNS1123Label(deployment); len(errs) > 0 {
		return fmt.Errorf("invalid deployment %q: %s", deployment, strings.Join(errs, "; "))
	}
	return nil
}

// validateQuantity parses a Kubernetes quantity string and rejects negative or
// unparseable values before any patch is sent.
func validateQuantity(field, raw string) error {
	q, err := resource.ParseQuantity(raw)
	if err != nil {
		return fmt.Errorf("params.%s %q is not a valid Kubernetes quantity: %v", field, raw, err)
	}
	if q.Sign() < 0 {
		return fmt.Errorf("params.%s %q must not be negative", field, raw)
	}
	return nil
}

// resolveContainer returns the container to patch. An explicit name must exist;
// an empty name is accepted only when the Deployment has exactly one container.
func resolveContainer(dep *appsv1.Deployment, requested string) (string, error) {
	containers := dep.Spec.Template.Spec.Containers
	if requested != "" {
		if errs := validation.IsDNS1123Label(requested); len(errs) > 0 {
			return "", fmt.Errorf("invalid container %q: %s", requested, strings.Join(errs, "; "))
		}
		for _, c := range containers {
			if c.Name == requested {
				return requested, nil
			}
		}
		names := make([]string, 0, len(containers))
		for _, c := range containers {
			names = append(names, c.Name)
		}
		return "", fmt.Errorf("deployment %s/%s has no container %q (containers: %v)", dep.Namespace, dep.Name, requested, names)
	}
	if len(containers) == 1 {
		return containers[0].Name, nil
	}
	names := make([]string, 0, len(containers))
	for _, c := range containers {
		names = append(names, c.Name)
	}
	return "", fmt.Errorf("deployment %s/%s has %d containers; params.container is required (containers: %v)", dep.Namespace, dep.Name, len(containers), names)
}

// describeResourcePatch renders a short human-readable description of the
// patched resource fields.
func describeResourcePatch(container string, params *ActionParams) string {
	parts := make([]string, 0, 5)
	if params.CPURequest != "" {
		parts = append(parts, "cpu_request="+params.CPURequest)
	}
	if params.CPULimit != "" {
		parts = append(parts, "cpu_limit="+params.CPULimit)
	}
	if params.MemoryRequest != "" {
		parts = append(parts, "memory_request="+params.MemoryRequest)
	}
	if params.MemoryLimit != "" {
		parts = append(parts, "memory_limit="+params.MemoryLimit)
	}
	return container + ": " + strings.Join(parts, ", ")
}

// cleanRollbackTemplate deep-copies a ReplicaSet pod template and strips the
// controller-owned labels/annotations that must not be copied into the
// Deployment template.
func cleanRollbackTemplate(rs *appsv1.ReplicaSet) *corev1.PodTemplateSpec {
	t := rs.Spec.Template.DeepCopy()
	if t.Labels != nil {
		delete(t.Labels, "pod-template-hash")
	}
	if t.Annotations != nil {
		delete(t.Annotations, "deployment.kubernetes.io/revision")
	}
	return t
}

// revisionOf reads deployment.kubernetes.io/revision from an object.
func revisionOf(obj metav1.Object) (int, bool) {
	annotations := obj.GetAnnotations()
	if annotations == nil {
		return 0, false
	}
	raw := strings.TrimSpace(annotations["deployment.kubernetes.io/revision"])
	if raw == "" {
		return 0, false
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, false
	}
	return n, true
}
