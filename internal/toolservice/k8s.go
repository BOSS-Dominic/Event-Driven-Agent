package toolservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"

	toolsv1 "github.com/BOSS-Dominic/Event-Driven-Agent/gen/go/edap/tools/v1"
)

type k8sCondition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	Message            string `json:"message,omitempty"`
	LastTransitionTime string `json:"last_transition_time,omitempty"`
}

type containerStatus struct {
	Name                  string `json:"name"`
	Image                 string `json:"image,omitempty"`
	Ready                 bool   `json:"ready"`
	RestartCount          int32  `json:"restart_count"`
	State                 string `json:"state,omitempty"`
	Reason                string `json:"reason,omitempty"`
	Message               string `json:"message,omitempty"`
	ExitCode              int32  `json:"exit_code,omitempty"`
	LastTerminationReason string `json:"last_termination_reason,omitempty"`
	LastExitCode          int32  `json:"last_exit_code,omitempty"`
}

type podDetails struct {
	Kind           string            `json:"kind"`
	Namespace      string            `json:"namespace"`
	Name           string            `json:"name"`
	Phase          string            `json:"phase"`
	Reason         string            `json:"reason,omitempty"`
	Message        string            `json:"message,omitempty"`
	NodeName       string            `json:"node_name,omitempty"`
	QoSClass       string            `json:"qos_class,omitempty"`
	ServiceAccount string            `json:"service_account,omitempty"`
	StartTime      string            `json:"start_time,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Conditions     []k8sCondition    `json:"conditions,omitempty"`
	Containers     []containerStatus `json:"containers,omitempty"`
	InitContainers []containerStatus `json:"init_containers,omitempty"`
}

type nodeDetails struct {
	Kind          string            `json:"kind"`
	Name          string            `json:"name"`
	Unschedulable bool              `json:"unschedulable"`
	Conditions    []k8sCondition    `json:"conditions,omitempty"`
	Capacity      map[string]string `json:"capacity,omitempty"`
	Allocatable   map[string]string `json:"allocatable,omitempty"`
	Addresses     []string          `json:"addresses,omitempty"`
	Taints        []string          `json:"taints,omitempty"`
}

type pvcDetails struct {
	Kind              string            `json:"kind"`
	Namespace         string            `json:"namespace"`
	Name              string            `json:"name"`
	Phase             string            `json:"phase"`
	StorageClassName  string            `json:"storage_class_name,omitempty"`
	VolumeName        string            `json:"volume_name,omitempty"`
	AccessModes       []string          `json:"access_modes,omitempty"`
	Capacity          map[string]string `json:"capacity,omitempty"`
	Conditions        []k8sCondition    `json:"conditions,omitempty"`
	CreationTimestamp string            `json:"creation_timestamp,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
}

type deploymentDetails struct {
	Kind              string            `json:"kind"`
	Namespace         string            `json:"namespace"`
	Name              string            `json:"name"`
	DesiredReplicas   int32             `json:"desired_replicas"`
	Replicas          int32             `json:"replicas"`
	ReadyReplicas     int32             `json:"ready_replicas"`
	AvailableReplicas int32             `json:"available_replicas"`
	UpdatedReplicas   int32             `json:"updated_replicas"`
	Conditions        []k8sCondition    `json:"conditions,omitempty"`
	Selector          map[string]string `json:"selector,omitempty"`
	CreationTimestamp string            `json:"creation_timestamp,omitempty"`
}

type serviceDetails struct {
	Kind           string            `json:"kind"`
	Namespace      string            `json:"namespace"`
	Name           string            `json:"name"`
	Type           string            `json:"type"`
	ClusterIP      string            `json:"cluster_ip,omitempty"`
	ExternalIPs    []string          `json:"external_ips,omitempty"`
	Ports          []string          `json:"ports,omitempty"`
	Selector       map[string]string `json:"selector,omitempty"`
	CreationTime   string            `json:"creation_timestamp,omitempty"`
	LoadBalancerIP string            `json:"load_balancer_ip,omitempty"`
}

// DescribeKubernetes returns a read-only, normalized view of one Kubernetes object.
func (s *Service) DescribeKubernetes(ctx context.Context, req *toolsv1.DescribeKubernetesRequest) (*toolsv1.DescribeKubernetesResponse, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	kind := strings.ToLower(strings.TrimSpace(req.GetKind()))
	namespace := strings.TrimSpace(req.GetNamespace())
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}

	switch kind {
	case "pod":
		if err := s.checkNamespace(namespace); err != nil {
			return nil, err
		}
		pod, err := s.k8s.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, mapKubernetesError(err, "get pod")
		}
		details := podDetailsFrom(pod)
		events := s.describeEvents(ctx, namespace, "Pod", name)
		raw, _ := json.Marshal(details)
		return &toolsv1.DescribeKubernetesResponse{
			Summary:     podSummary(details),
			DetailsJson: string(raw),
			Events:      events,
		}, nil

	case "node":
		node, err := s.k8s.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, mapKubernetesError(err, "get node")
		}
		details := nodeDetailsFrom(node)
		events := s.describeEvents(ctx, metav1.NamespaceAll, "Node", name)
		raw, _ := json.Marshal(details)
		return &toolsv1.DescribeKubernetesResponse{
			Summary:     nodeSummary(details),
			DetailsJson: string(raw),
			Events:      events,
		}, nil

	case "pvc", "persistentvolumeclaim":
		if err := s.checkNamespace(namespace); err != nil {
			return nil, err
		}
		pvc, err := s.k8s.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, mapKubernetesError(err, "get pvc")
		}
		details := pvcDetailsFrom(pvc)
		events := s.describeEvents(ctx, namespace, "PersistentVolumeClaim", name)
		raw, _ := json.Marshal(details)
		return &toolsv1.DescribeKubernetesResponse{
			Summary:     pvcSummary(details),
			DetailsJson: string(raw),
			Events:      events,
		}, nil

	case "deployment":
		if err := s.checkNamespace(namespace); err != nil {
			return nil, err
		}
		dep, err := s.k8s.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, mapKubernetesError(err, "get deployment")
		}
		details := deploymentDetailsFrom(dep)
		events := s.describeEvents(ctx, namespace, "Deployment", name)
		raw, _ := json.Marshal(details)
		return &toolsv1.DescribeKubernetesResponse{
			Summary:     deploymentSummary(details),
			DetailsJson: string(raw),
			Events:      events,
		}, nil

	case "service":
		if err := s.checkNamespace(namespace); err != nil {
			return nil, err
		}
		svc, err := s.k8s.CoreV1().Services(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, mapKubernetesError(err, "get service")
		}
		details := serviceDetailsFrom(svc)
		events := s.describeEvents(ctx, namespace, "Service", name)
		raw, _ := json.Marshal(details)
		return &toolsv1.DescribeKubernetesResponse{
			Summary:     serviceSummary(details),
			DetailsJson: string(raw),
			Events:      events,
		}, nil

	default:
		return nil, status.Errorf(codes.InvalidArgument, "unsupported kind %q (allowed: pod, node, pvc, deployment, service)", kind)
	}
}

// GetPodLogs returns the tail of one container's logs. Logs are capped at
// 1 MiB so a chatty container cannot exhaust the agent context.
func (s *Service) GetPodLogs(ctx context.Context, req *toolsv1.GetPodLogsRequest) (*toolsv1.GetPodLogsResponse, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	namespace := strings.TrimSpace(req.GetNamespace())
	pod := strings.TrimSpace(req.GetPod())
	if err := s.checkNamespace(namespace); err != nil {
		return nil, err
	}
	if pod == "" {
		return nil, status.Error(codes.InvalidArgument, "pod is required")
	}
	tailLines := int64(req.GetTailLines())
	if tailLines <= 0 {
		tailLines = 100
	}
	if tailLines > 1000 {
		tailLines = 1000
	}

	opts := &corev1.PodLogOptions{
		Container: strings.TrimSpace(req.GetContainer()),
		TailLines: &tailLines,
	}
	stream, err := s.k8s.CoreV1().Pods(namespace).GetLogs(pod, opts).Stream(ctx)
	if err != nil {
		return nil, mapKubernetesError(err, "get pod logs")
	}
	defer stream.Close()

	logs, err := io.ReadAll(io.LimitReader(stream, 1<<20))
	if err != nil {
		return nil, mapKubernetesError(err, "read pod logs")
	}
	return &toolsv1.GetPodLogsResponse{Logs: string(logs)}, nil
}

// ListKubernetesEvents returns recent events for one namespaced object.
func (s *Service) ListKubernetesEvents(ctx context.Context, req *toolsv1.ListKubernetesEventsRequest) (*toolsv1.ListKubernetesEventsResponse, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()

	namespace := strings.TrimSpace(req.GetNamespace())
	if namespace == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace is required")
	}
	if err := s.checkNamespace(namespace); err != nil {
		return nil, err
	}
	events, err := s.listEvents(ctx, namespace, strings.TrimSpace(req.GetKind()), strings.TrimSpace(req.GetName()), int(req.GetLimit()))
	if err != nil {
		return nil, mapKubernetesError(err, "list events")
	}
	return &toolsv1.ListKubernetesEventsResponse{Events: events}, nil
}

// describeEvents lists events for an object without failing the whole
// describe call when the event API is temporarily unavailable.
func (s *Service) describeEvents(ctx context.Context, namespace, kind, name string) []*toolsv1.KubernetesEvent {
	events, err := s.listEvents(ctx, namespace, kind, name, 20)
	if err != nil {
		s.logger.Warn("list events for describe failed",
			"namespace", namespace, "kind", kind, "name", name, "error", err)
		return nil
	}
	return events
}

func (s *Service) listEvents(ctx context.Context, namespace, kind, name string, limit int) ([]*toolsv1.KubernetesEvent, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}

	selector := fields.Set{}
	if name != "" {
		selector["involvedObject.name"] = name
	}
	if kind != "" {
		selector["involvedObject.kind"] = kind
	}
	opts := metav1.ListOptions{}
	if len(selector) > 0 {
		opts.FieldSelector = selector.AsSelector().String()
	}
	list, err := s.k8s.CoreV1().Events(namespace).List(ctx, opts)
	if err != nil {
		return nil, err
	}

	// Filter client-side as well: the fake client used in tests ignores field
	// selectors, and filtering here also guards against API server quirks.
	items := make([]corev1.Event, 0, len(list.Items))
	for _, ev := range list.Items {
		if kind != "" && !strings.EqualFold(ev.InvolvedObject.Kind, kind) {
			continue
		}
		if name != "" && ev.InvolvedObject.Name != name {
			continue
		}
		items = append(items, ev)
	}
	sort.SliceStable(items, func(i, j int) bool {
		return eventTime(items[i]).After(eventTime(items[j]))
	})
	if len(items) > limit {
		items = items[:limit]
	}

	out := make([]*toolsv1.KubernetesEvent, 0, len(items))
	for _, ev := range items {
		count := ev.Count
		if ev.Series != nil && ev.Series.Count > 0 {
			count = ev.Series.Count
		}
		ts := ""
		if t := eventTime(ev); !t.IsZero() {
			ts = t.UTC().Format(time.RFC3339)
		}
		out = append(out, &toolsv1.KubernetesEvent{
			Type:           ev.Type,
			Reason:         ev.Reason,
			Message:        ev.Message,
			Count:          count,
			LastTimestamp:  ts,
			InvolvedObject: ev.InvolvedObject.Kind + "/" + ev.InvolvedObject.Name,
		})
	}
	return out, nil
}

func eventTime(ev corev1.Event) time.Time {
	switch {
	case !ev.LastTimestamp.IsZero():
		return ev.LastTimestamp.Time
	case !ev.EventTime.IsZero():
		return ev.EventTime.Time
	case ev.Series != nil && !ev.Series.LastObservedTime.IsZero():
		return ev.Series.LastObservedTime.Time
	case !ev.CreationTimestamp.IsZero():
		return ev.CreationTimestamp.Time
	default:
		return time.Time{}
	}
}

func mapKubernetesError(err error, action string) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Errorf(codes.DeadlineExceeded, "%s timed out", action)
	}
	switch {
	case apierrors.IsNotFound(err):
		return status.Errorf(codes.NotFound, "%s: not found", action)
	case apierrors.IsForbidden(err):
		return status.Errorf(codes.PermissionDenied, "%s: forbidden", action)
	case apierrors.IsUnauthorized(err):
		return status.Errorf(codes.Unauthenticated, "%s: unauthorized", action)
	default:
		return status.Errorf(codes.Unavailable, "%s: %v", action, err)
	}
}

func conditionsFrom(in []corev1.PodCondition) []k8sCondition {
	out := make([]k8sCondition, 0, len(in))
	for _, c := range in {
		out = append(out, k8sCondition{
			Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message,
			LastTransitionTime: c.LastTransitionTime.UTC().Format(time.RFC3339),
		})
	}
	return out
}

func nodeConditionsFrom(in []corev1.NodeCondition) []k8sCondition {
	out := make([]k8sCondition, 0, len(in))
	for _, c := range in {
		out = append(out, k8sCondition{
			Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message,
			LastTransitionTime: c.LastTransitionTime.UTC().Format(time.RFC3339),
		})
	}
	return out
}

func pvcConditionsFrom(in []corev1.PersistentVolumeClaimCondition) []k8sCondition {
	out := make([]k8sCondition, 0, len(in))
	for _, c := range in {
		out = append(out, k8sCondition{
			Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message,
			LastTransitionTime: c.LastTransitionTime.UTC().Format(time.RFC3339),
		})
	}
	return out
}

func resourceStrings(in corev1.ResourceList) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[string(k)] = v.String()
	}
	return out
}

func containerStatusesFrom(in []corev1.ContainerStatus) []containerStatus {
	out := make([]containerStatus, 0, len(in))
	for _, cs := range in {
		item := containerStatus{
			Name:         cs.Name,
			Image:        cs.Image,
			Ready:        cs.Ready,
			RestartCount: cs.RestartCount,
		}
		switch {
		case cs.State.Running != nil:
			item.State = "running"
		case cs.State.Waiting != nil:
			item.State = "waiting"
			item.Reason = cs.State.Waiting.Reason
			item.Message = cs.State.Waiting.Message
		case cs.State.Terminated != nil:
			item.State = "terminated"
			item.Reason = cs.State.Terminated.Reason
			item.Message = cs.State.Terminated.Message
			item.ExitCode = cs.State.Terminated.ExitCode
		}
		if cs.LastTerminationState.Terminated != nil {
			item.LastTerminationReason = cs.LastTerminationState.Terminated.Reason
			item.LastExitCode = cs.LastTerminationState.Terminated.ExitCode
		}
		out = append(out, item)
	}
	return out
}

func podDetailsFrom(pod *corev1.Pod) podDetails {
	d := podDetails{
		Kind:           "Pod",
		Namespace:      pod.Namespace,
		Name:           pod.Name,
		Phase:          string(pod.Status.Phase),
		Reason:         pod.Status.Reason,
		Message:        pod.Status.Message,
		NodeName:       pod.Spec.NodeName,
		QoSClass:       string(pod.Status.QOSClass),
		ServiceAccount: pod.Spec.ServiceAccountName,
		Labels:         pod.Labels,
		Conditions:     conditionsFrom(pod.Status.Conditions),
		Containers:     containerStatusesFrom(pod.Status.ContainerStatuses),
		InitContainers: containerStatusesFrom(pod.Status.InitContainerStatuses),
	}
	if pod.Status.StartTime != nil {
		d.StartTime = pod.Status.StartTime.UTC().Format(time.RFC3339)
	}
	return d
}

func podSummary(d podDetails) string {
	parts := []string{fmt.Sprintf("pod %s/%s phase=%s", d.Namespace, d.Name, d.Phase)}
	if d.Reason != "" {
		parts = append(parts, "reason="+d.Reason)
	}
	if d.NodeName != "" {
		parts = append(parts, "node="+d.NodeName)
	}
	for _, c := range append(append([]containerStatus{}, d.InitContainers...), d.Containers...) {
		if c.State == "waiting" || c.LastTerminationReason != "" || c.RestartCount > 0 || !c.Ready {
			part := fmt.Sprintf("container %s state=%s restarts=%d ready=%t", c.Name, c.State, c.RestartCount, c.Ready)
			if c.Reason != "" {
				part += " reason=" + c.Reason
			}
			if c.LastTerminationReason != "" {
				part += fmt.Sprintf(" last_termination=%s exit=%d", c.LastTerminationReason, c.LastExitCode)
			}
			parts = append(parts, part)
		}
	}
	if d.Message != "" {
		parts = append(parts, "message="+truncate(d.Message, 300))
	}
	for _, c := range d.Conditions {
		if c.Status != string(corev1.ConditionTrue) && (c.Reason != "" || c.Message != "") {
			parts = append(parts, fmt.Sprintf("condition %s=%s reason=%s message=%s", c.Type, c.Status, c.Reason, truncate(c.Message, 300)))
		}
	}
	return strings.Join(parts, "; ")
}

func nodeDetailsFrom(node *corev1.Node) nodeDetails {
	d := nodeDetails{
		Kind:          "Node",
		Name:          node.Name,
		Unschedulable: node.Spec.Unschedulable,
		Conditions:    nodeConditionsFrom(node.Status.Conditions),
		Capacity:      resourceStrings(node.Status.Capacity),
		Allocatable:   resourceStrings(node.Status.Allocatable),
	}
	for _, addr := range node.Status.Addresses {
		d.Addresses = append(d.Addresses, fmt.Sprintf("%s=%s", addr.Type, addr.Address))
	}
	for _, taint := range node.Spec.Taints {
		d.Taints = append(d.Taints, fmt.Sprintf("%s=%s:%s", taint.Key, taint.Value, taint.Effect))
	}
	return d
}

func nodeSummary(d nodeDetails) string {
	ready := "unknown"
	for _, c := range d.Conditions {
		if c.Type == string(corev1.NodeReady) {
			ready = c.Status
		}
	}
	summary := fmt.Sprintf("node %s ready=%s unschedulable=%t", d.Name, ready, d.Unschedulable)
	if d.Capacity["cpu"] != "" || d.Capacity["memory"] != "" {
		summary += fmt.Sprintf(" capacity_cpu=%s capacity_memory=%s", d.Capacity["cpu"], d.Capacity["memory"])
	}
	for _, c := range d.Conditions {
		if c.Type != string(corev1.NodeReady) && c.Status == string(corev1.ConditionTrue) {
			summary += fmt.Sprintf(" %s=True", c.Type)
		}
	}
	return summary
}

func pvcDetailsFrom(pvc *corev1.PersistentVolumeClaim) pvcDetails {
	d := pvcDetails{
		Kind:              "PersistentVolumeClaim",
		Namespace:         pvc.Namespace,
		Name:              pvc.Name,
		Phase:             string(pvc.Status.Phase),
		VolumeName:        pvc.Spec.VolumeName,
		Capacity:          resourceStrings(pvc.Status.Capacity),
		Conditions:        pvcConditionsFrom(pvc.Status.Conditions),
		CreationTimestamp: pvc.CreationTimestamp.UTC().Format(time.RFC3339),
		Labels:            pvc.Labels,
	}
	if pvc.Spec.StorageClassName != nil {
		d.StorageClassName = *pvc.Spec.StorageClassName
	}
	for _, mode := range pvc.Spec.AccessModes {
		d.AccessModes = append(d.AccessModes, string(mode))
	}
	return d
}

func pvcSummary(d pvcDetails) string {
	summary := fmt.Sprintf("pvc %s/%s phase=%s storage_class=%s", d.Namespace, d.Name, d.Phase, d.StorageClassName)
	if d.VolumeName != "" {
		summary += " volume=" + d.VolumeName
	}
	for _, c := range d.Conditions {
		if c.Reason != "" || c.Message != "" {
			summary += fmt.Sprintf("; condition %s=%s reason=%s message=%s", c.Type, c.Status, c.Reason, truncate(c.Message, 200))
		}
	}
	return summary
}

func deploymentConditionsFrom(in []appsv1.DeploymentCondition) []k8sCondition {
	out := make([]k8sCondition, 0, len(in))
	for _, c := range in {
		out = append(out, k8sCondition{
			Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message,
			LastTransitionTime: c.LastTransitionTime.UTC().Format(time.RFC3339),
		})
	}
	return out
}

func deploymentDetailsFrom(dep *appsv1.Deployment) deploymentDetails {
	d := deploymentDetails{
		Kind:              "Deployment",
		Namespace:         dep.Namespace,
		Name:              dep.Name,
		DesiredReplicas:   dep.Status.Replicas,
		Replicas:          dep.Status.Replicas,
		ReadyReplicas:     dep.Status.ReadyReplicas,
		AvailableReplicas: dep.Status.AvailableReplicas,
		UpdatedReplicas:   dep.Status.UpdatedReplicas,
		Conditions:        deploymentConditionsFrom(dep.Status.Conditions),
		CreationTimestamp: dep.CreationTimestamp.UTC().Format(time.RFC3339),
	}
	if dep.Spec.Replicas != nil {
		d.DesiredReplicas = *dep.Spec.Replicas
	}
	if dep.Spec.Selector != nil {
		d.Selector = dep.Spec.Selector.MatchLabels
	}
	return d
}

func deploymentSummary(d deploymentDetails) string {
	summary := fmt.Sprintf("deployment %s/%s desired=%d current=%d ready=%d available=%d updated=%d",
		d.Namespace, d.Name, d.DesiredReplicas, d.Replicas, d.ReadyReplicas, d.AvailableReplicas, d.UpdatedReplicas)
	for _, c := range d.Conditions {
		if c.Status != string(corev1.ConditionTrue) || c.Message != "" {
			summary += fmt.Sprintf("; condition %s=%s reason=%s message=%s", c.Type, c.Status, c.Reason, truncate(c.Message, 200))
		}
	}
	return summary
}

func serviceDetailsFrom(svc *corev1.Service) serviceDetails {
	d := serviceDetails{
		Kind:           "Service",
		Namespace:      svc.Namespace,
		Name:           svc.Name,
		Type:           string(svc.Spec.Type),
		ClusterIP:      svc.Spec.ClusterIP,
		ExternalIPs:    svc.Spec.ExternalIPs,
		Selector:       svc.Spec.Selector,
		CreationTime:   svc.CreationTimestamp.UTC().Format(time.RFC3339),
		LoadBalancerIP: svc.Spec.LoadBalancerIP,
	}
	for _, port := range svc.Spec.Ports {
		d.Ports = append(d.Ports, fmt.Sprintf("%d/%s->%s", port.Port, port.Protocol, port.TargetPort.String()))
	}
	return d
}

func serviceSummary(d serviceDetails) string {
	summary := fmt.Sprintf("service %s/%s type=%s cluster_ip=%s", d.Namespace, d.Name, d.Type, d.ClusterIP)
	if len(d.Ports) > 0 {
		summary += " ports=" + strings.Join(d.Ports, ",")
	}
	if len(d.Selector) > 0 {
		summary += " selector="
		keys := make([]string, 0, len(d.Selector))
		for k := range d.Selector {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+"="+d.Selector[k])
		}
		summary += strings.Join(parts, ",")
	}
	return summary
}
