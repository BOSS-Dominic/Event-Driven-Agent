{{/*
Chart name, overridable with nameOverride.
*/}}
{{- define "edap.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Release-scoped base name. With the documented release name `edap` this is
simply `edap`, so resources are edap-gateway, edap-aggregator, ... and the
Prometheus scrape targets (ServiceMonitors) stay predictable.
*/}}
{{- define "edap.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
Common labels applied to every object.
*/}}
{{- define "edap.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "edap.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: edap
{{- end -}}

{{/*
Selector labels for one component. Call with (dict "root" $ "component" "gateway").
Services, Deployments and ServiceMonitors all use the same three labels so the
ServiceMonitor selector can target exactly one Service.
*/}}
{{- define "edap.selectorLabels" -}}
app.kubernetes.io/name: {{ include "edap.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/*
Pod labels = common labels + component label.
Call with (dict "root" $ "component" "gateway").
*/}}
{{- define "edap.podLabels" -}}
{{- include "edap.labels" .root }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/*
Optional secret-backed env vars shared by every pod that talks to the tool
service. All references are optional so the chart starts without a secret.
*/}}
{{- define "edap.toolSecretEnv" -}}
- name: TOOL_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: TOOL_API_KEY
      optional: true
{{- end -}}

{{/*
Optional LLM env vars for the Python agent consumer and API.
*/}}
{{- define "edap.llmSecretEnv" -}}
- name: LLM_BASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_BASE_URL
      optional: true
- name: LLM_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_API_KEY
      optional: true
- name: LLM_MODEL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_MODEL
      optional: true
- name: LLM_TEMPERATURE
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_TEMPERATURE
      optional: true
- name: LLM_TIMEOUT_SECONDS
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_TIMEOUT_SECONDS
      optional: true
- name: LLM_MAX_RETRIES
  valueFrom:
    secretKeyRef:
      name: {{ .Values.secrets.existingSecret }}
      key: LLM_MAX_RETRIES
      optional: true
{{- end -}}

{{/*
RAG configuration shared by the MCP server and the agent. The index lives on
an emptyDir; with RAG_AUTO_INGEST=false search_runbook returns an empty result
set instead of trying to download the ONNX embedding model inside kind.
*/}}
{{- define "edap.ragEnv" -}}
- name: RAG_VECTOR_STORE
  value: chroma
- name: RAG_PERSIST_DIR
  value: /tmp/rag/chroma
- name: RAG_COLLECTION
  value: edap_runbooks
- name: RAG_CORPUS_PATHS
  value: runbooks,reports,docs/architecture.md
- name: RAG_EMBEDDING
  value: chroma-default
- name: RAG_TOP_K
  value: "5"
- name: HOME
  value: /tmp
- name: PYTHONUNBUFFERED
  value: "1"
{{- end -}}

{{/*
Tool-service address and MCP URL, both derived from the release name.
*/}}
{{- define "edap.toolServiceAddr" -}}
{{ include "edap.fullname" . }}-tool-service:{{ .Values.toolService.grpcPort }}
{{- end -}}

{{- define "edap.mcpURL" -}}
http://{{ include "edap.fullname" . }}-mcp:{{ .Values.mcp.port }}/mcp
{{- end -}}

{{/*
Env shared by the MCP server and the agent consumer/API.
*/}}
{{- define "edap.agentCommonEnv" -}}
- name: TOOL_SERVICE_ADDR
  value: {{ include "edap.toolServiceAddr" . | quote }}
- name: MCP_URL
  value: {{ include "edap.mcpURL" . | quote }}
- name: TOOL_TIMEOUT_SECONDS
  value: "10"
- name: AGENT_GUARDRAILS
  value: "true"
- name: AGENT_MAX_STEPS
  value: "6"
- name: AGENT_ALLOWED_TOOLS
  value: "query_metrics,k8s_describe,k8s_logs,k8s_events,search_runbook,calculate_capacity"
- name: LOG_LEVEL
  value: "INFO"
{{- end -}}

{{/*
Name of the migrations ConfigMap the executor mounts.
*/}}
{{- define "edap.migrationsConfigMap" -}}
{{- if .Values.migrations.existingConfigMap -}}
{{- .Values.migrations.existingConfigMap -}}
{{- else -}}
{{- include "edap.fullname" . }}-migrations
{{- end -}}
{{- end -}}
