package model

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
)

// AlertmanagerWebhook is the subset of the Alertmanager v4 webhook payload we
// consume. See https://prometheus.io/docs/alerting/latest/configuration/#webhook_config
type AlertmanagerWebhook struct {
	Version           string              `json:"version"`
	GroupKey          string              `json:"groupKey"`
	TruncatedAlerts   int                 `json:"truncatedAlerts"`
	Status            string              `json:"status"`
	Receiver          string              `json:"receiver"`
	GroupLabels       map[string]string   `json:"groupLabels"`
	CommonLabels      map[string]string   `json:"commonLabels"`
	CommonAnnotations map[string]string   `json:"commonAnnotations"`
	ExternalURL       string              `json:"externalURL"`
	Alerts            []AlertmanagerAlert `json:"alerts"`
}

// AlertmanagerAlert is one alert inside a webhook notification.
type AlertmanagerAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     time.Time         `json:"startsAt"`
	EndsAt       time.Time         `json:"endsAt"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}

// ParsedAlerts is the result of normalizing a webhook notification.
type ParsedAlerts struct {
	Events  []Event
	Ignored int // resolved or malformed alerts that are not ingested
}

// alertTypeMap maps the Prometheus alert names (alerts/*.yaml) to the event
// type the agent understands. Unknown alert names fall back to snake_case.
var alertTypeMap = map[string]string{
	"KubePodPendingFault":       "pod_pending",
	"KubePodCrashLoopFault":     "crashloop_backoff",
	"KubePodImagePullFault":     "image_pull_backoff",
	"KubePodOOMKilledFault":     "oom_killed",
	"KubePVCPendingFault":       "pvc_pending",
	"KubeKafkaConsumerLagFault": "consumer_lag",
	"KubeHTTP5xxFault":          "http_5xx",
	"VLLMTTFTDegradation":       "ttft_degradation",
	"KubeNodeNotReadyFault":     "node_not_ready",
}

// ParseAlertmanager converts one Alertmanager webhook delivery into events.
// Only firing alerts become events; resolved alerts, alerts without an
// alertname and alerts without a startsAt timestamp are counted as ignored so
// the webhook still succeeds.
//
// The event_id is deterministic on the alert fingerprint, its startsAt and
// its status. Alertmanager retries the same notification on 5xx, so a retry
// produces byte-identical events and the aggregator's idempotency check
// collapses them. A missing startsAt is therefore rejected rather than
// replaced with the current time, which would make the event_id nondeterministic
// across retries.
func ParseAlertmanager(raw []byte) (ParsedAlerts, error) {
	var payload AlertmanagerWebhook
	if err := json.Unmarshal(raw, &payload); err != nil {
		return ParsedAlerts{}, fmt.Errorf("decode alertmanager webhook: %w", err)
	}

	var result ParsedAlerts
	for _, alert := range payload.Alerts {
		if alert.Status != "" && alert.Status != "firing" {
			result.Ignored++
			continue
		}
		ev, ok := eventFromAlert(alert, payload)
		if !ok {
			result.Ignored++
			continue
		}
		result.Events = append(result.Events, ev)
	}
	return result, nil
}

func eventFromAlert(alert AlertmanagerAlert, payload AlertmanagerWebhook) (Event, bool) {
	alertname := strings.TrimSpace(alert.Labels["alertname"])
	if alertname == "" || alert.StartsAt.IsZero() {
		return Event{}, false
	}

	startsAt := alert.StartsAt.UTC()

	fingerprint := fingerprintFor(alert)
	status := alert.Status
	if status == "" {
		status = "firing"
	}

	// Deterministic across Alertmanager retries; unique across distinct
	// firings because startsAt changes when an alert re-fires.
	eventID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(
		"edap:alert:"+fingerprint+"|"+startsAt.Format(time.RFC3339Nano)+"|"+status,
	)).String()

	eventPayload := map[string]any{
		"alertname":     alertname,
		"status":        status,
		"labels":        alert.Labels,
		"annotations":   alert.Annotations,
		"starts_at":     startsAt.Format(time.RFC3339Nano),
		"generator_url": alert.GeneratorURL,
		"receiver":      payload.Receiver,
		"external_url":  payload.ExternalURL,
		"group_key":     payload.GroupKey,
	}
	if !alert.EndsAt.IsZero() {
		eventPayload["ends_at"] = alert.EndsAt.UTC().Format(time.RFC3339Nano)
	}

	return Event{
		SchemaVersion: SchemaVersion,
		EventID:       eventID,
		Source:        "alertmanager",
		Type:          alertType(alertname),
		Severity:      normalizeSeverity(alert.Labels["severity"]),
		Fingerprint:   fingerprint,
		OccurredAt:    startsAt,
		TraceID:       eventID,
		Payload:       eventPayload,
	}, true
}

// fingerprintFor builds the dedupe key from all alert labels, sorted for
// determinism. Alertmanager's own fingerprint is the fallback when labels are
// missing.
func fingerprintFor(alert AlertmanagerAlert) string {
	if len(alert.Labels) == 0 {
		if alert.Fingerprint != "" {
			return "alertmanager=" + alert.Fingerprint
		}
		return "unknown"
	}
	keys := make([]string, 0, len(alert.Labels))
	for k := range alert.Labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+alert.Labels[k])
	}
	return strings.Join(parts, ";")
}

func normalizeSeverity(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "critical", "error", "fatal", "p1":
		return "critical"
	case "info", "none":
		return "info"
	default:
		return "warning"
	}
}

func alertType(alertname string) string {
	if t, ok := alertTypeMap[alertname]; ok {
		return t
	}
	name := alertname
	if trimmed := strings.TrimSuffix(alertname, "Fault"); trimmed != alertname {
		name = trimmed
	}
	if t := snakeCase(name); t != "" {
		return t
	}
	// A name like "Fault" or "---" normalizes to an empty string; fall back to
	// a non-empty type so the event still passes validation.
	return "unknown"
}

// snakeCase converts CamelCase/HTTPServer5xx to snake_case. Used only for
// alert names that are not in alertTypeMap, so an unmapped rule still yields a
// stable event type instead of an empty field.
func snakeCase(s string) string {
	var b strings.Builder
	runes := []rune(s)
	for i, r := range runes {
		if unicode.IsUpper(r) {
			prev := rune(0)
			if i > 0 {
				prev = runes[i-1]
			}
			// Insert a boundary before an uppercase letter that follows a
			// lowercase/digit, or before the last letter of an acronym
			// ("HTTPRequest" -> "http_request").
			startsAcronymWord := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if i > 0 && (unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && startsAcronymWord)) {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			continue
		}
		b.WriteByte('_')
	}
	return strings.Trim(b.String(), "_")
}
