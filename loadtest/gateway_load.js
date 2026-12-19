// Bounded Alertmanager-v4 webhook load for the EDAP gateway.
//
// What it does
// ------------
// Sends realistic Alertmanager v4 webhook payloads (one firing alert per
// notification) to POST /webhook at a controlled constant-arrival rate.
// A bounded set of fingerprints is used so every run exercises all three
// aggregator outcomes:
//
//   * unique event per alert (fresh startsAt, same labels/fingerprint) ->
//     the first one in a 5-minute window is `processed` (one incident), the
//     rest are `suppressed` by window aggregation;
//   * an intentional redelivery of an earlier, byte-identical payload
//     (same labels AND same startsAt -> same deterministic event_id) ->
//     the aggregator records it as `duplicate` (idempotency).
//
// The event schedule is deterministic in `exec.scenario.iterationInTest`, so
// the number of unique events, intentional duplicate deliveries, fingerprints
// and event_ids is known before the run and can be reconciled against Kafka,
// Redis and the aggregator metrics by scripts/k6_loadtest.py.
//
// Environment (all optional; scripts/k6_loadtest.py sets them):
//   GATEWAY_URL             default http://127.0.0.1:18000
//   WEBHOOK_PATH            default /webhook
//   RUN_ID                  default k6-<unix-ms>; becomes the `run` label and
//                           is the dedicated run fingerprint prefix
//   UNIQUE_FINGERPRINTS     default 6 (one realistic alert type per fingerprint)
//   EVENTS_PER_FINGERPRINT  default 40 (distinct startsAt -> distinct event_id,
//                           same fingerprint -> same 5-minute window)
//   DUPLICATES              default 60 intentional redeliveries of earlier events
//   DURATION_SECONDS        default 30
//   RATE                    default round(total events / duration), requests/s
//   WINDOW_BASE_MS          default current 5-minute boundary (epoch ms). All
//                           startsAt values are WINDOW_BASE_MS + seq ms so every
//                           event for a fingerprint is in the same aggregation
//                           window and the run's window attribution is exact.
//   REQUEST_TIMEOUT         default 5s
//
// Run (from the repo root):
//   logs\k6\bin\k6.exe run loadtest\gateway_load.js
//   scripts\k6_loadtest.py            # recommended: baseline, drain, reconcile
//
// The default is 300 events in 30s (240 unique + 60 intentional duplicates) at
// 10 req/s, i.e. 6 distinct alerts/fingerprints. It is deliberately bounded:
// no more than one incident per fingerprint per window (6 incidents), so the
// live agent/LLM sees at most a handful of new incidents.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import exec from 'k6/execution';

function envInt(name, fallback) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number.parseInt(raw, 10);
  if (!Number.isFinite(n) || n < 0 || String(n) !== String(raw).trim()) {
    throw new Error(`${name} must be a non-negative integer, got "${raw}"`);
  }
  return n;
}

const GATEWAY_URL = (__ENV.GATEWAY_URL || 'http://127.0.0.1:18000').replace(/\/+$/, '');
const WEBHOOK_PATH = __ENV.WEBHOOK_PATH || '/webhook';
const RUN_ID = __ENV.RUN_ID || `k6-${Date.now()}`;
const UNIQUE_FINGERPRINTS = envInt('UNIQUE_FINGERPRINTS', 6);
const EVENTS_PER_FINGERPRINT = envInt('EVENTS_PER_FINGERPRINT', 40);
const DUPLICATES = envInt('DUPLICATES', 60);
const DURATION_SECONDS = envInt('DURATION_SECONDS', 30);
const UNIQUE_EVENTS = UNIQUE_FINGERPRINTS * EVENTS_PER_FINGERPRINT;
const TOTAL_EVENTS = UNIQUE_EVENTS + DUPLICATES;
const RATE = envInt('RATE', Math.max(1, Math.round(TOTAL_EVENTS / DURATION_SECONDS)));
const WINDOW_BASE_MS = envInt('WINDOW_BASE_MS', Math.floor(Date.now() / 300000) * 300000);
const WINDOW_SECONDS = 300;
const REQUEST_TIMEOUT = __ENV.REQUEST_TIMEOUT || '5s';
const WINDOW_BASE_ISO = new Date(WINDOW_BASE_MS).toISOString();

if (UNIQUE_FINGERPRINTS < 1) throw new Error('UNIQUE_FINGERPRINTS must be >= 1');
if (EVENTS_PER_FINGERPRINT < 1) throw new Error('EVENTS_PER_FINGERPRINT must be >= 1');
if (DUPLICATES > UNIQUE_EVENTS) throw new Error('DUPLICATES must be <= unique events so each redelivery targets an earlier event');
if (RATE * DURATION_SECONDS < TOTAL_EVENTS) {
  throw new Error(`RATE (${RATE}) * DURATION_SECONDS (${DURATION_SECONDS}) must be >= TOTAL_EVENTS (${TOTAL_EVENTS})`);
}

// ---------------------------------------------------------------------------
// Realistic alert shapes. Every fingerprint gets a unique `run` label and a
// type-specific identity label (pod / instance) that carries the run id, so
// fingerprints can never collide with real alerts or with another run.
// scripts/k6_loadtest.py replicates the exact label sets to compute the
// expected incident/action ids.
// ---------------------------------------------------------------------------
const ALERT_SPECS = [
  {
    key: 'pod_pending',
    alertname: 'KubePodPendingFault',
    severity: 'warning',
    identity: (run, i) => ({ namespace: 'faults', pod: `k6-load-${run}-${i}` }),
    summary: (id) => `Pod ${id} is Pending`,
    description: (id) => `namespace=faults pod=${id} is Pending and not scheduled (synthetic k6 load)`,
    expr: 'kube_pod_status_phase{namespace="faults",phase="Pending"} == 1',
  },
  {
    key: 'crashloop_backoff',
    alertname: 'KubePodCrashLoopFault',
    severity: 'warning',
    identity: (run, i) => ({ container: 'app', namespace: 'faults', pod: `k6-load-${run}-${i}` }),
    summary: (id) => `Pod ${id} is CrashLoopBackOff`,
    description: (id) => `namespace=faults pod=${id} container=app is CrashLoopBackOff (synthetic k6 load)`,
    expr: 'kube_pod_container_status_waiting_reason{namespace="faults",reason="CrashLoopBackOff"} == 1',
  },
  {
    key: 'oom_killed',
    alertname: 'KubePodOOMKilledFault',
    severity: 'critical',
    identity: (run, i) => ({ container: 'app', namespace: 'faults', pod: `k6-load-${run}-${i}` }),
    summary: (id) => `Pod ${id} was OOMKilled`,
    description: (id) => `namespace=faults pod=${id} container=app was OOMKilled (synthetic k6 load)`,
    expr: 'kube_pod_container_status_last_terminated_reason{namespace="faults",reason="OOMKilled"} == 1',
  },
  {
    key: 'http_5xx',
    alertname: 'KubeHTTP5xxFault',
    severity: 'warning',
    identity: (run, i) => ({ instance: `k6-load-${run}-${i}`, route: '/api', service: 'fault-http' }),
    summary: () => 'HTTP 5xx ratio is high',
    description: () => 'route=/api 5xx ratio is high (synthetic k6 load)',
    expr: 'sum(rate(edap_http_requests_total{route="/api",code=~"5.."}[1m])) / clamp_min(sum(rate(edap_http_requests_total{route="/api"}[1m])), 0.001) > 0.2',
  },
  {
    key: 'consumer_lag',
    alertname: 'KubeKafkaConsumerLagFault',
    severity: 'warning',
    identity: (run, i) => ({ group: 'aggregator', instance: `k6-load-${run}-${i}`, topic: 'raw_events' }),
    summary: () => 'Aggregator consumer lag is high',
    description: () => 'group=aggregator topic=raw_events total lag is high (synthetic k6 load)',
    expr: 'sum(edap_consumer_lag{group="aggregator",topic="raw_events"}) > 100',
  },
  {
    key: 'image_pull_backoff',
    alertname: 'KubePodImagePullFault',
    severity: 'warning',
    identity: (run, i) => ({ container: 'app', namespace: 'faults', pod: `k6-load-${run}-${i}` }),
    summary: (id) => `Pod ${id} is ImagePullBackOff`,
    description: (id) => `namespace=faults pod=${id} container=app is ImagePullBackOff (synthetic k6 load)`,
    expr: 'kube_pod_container_status_waiting_reason{namespace="faults",reason="ImagePullBackOff"} == 1',
  },
];

function fnv1a32(text, seed) {
  let hash = seed >>> 0;
  for (let i = 0; i < text.length; i++) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash >>> 0;
}

function hexFingerprint(labels) {
  const canonical = Object.keys(labels)
    .sort()
    .map((k) => `${k}=${labels[k]}`)
    .join(';');
  const a = fnv1a32(canonical, 0x811c9dc5).toString(16).padStart(8, '0');
  const b = fnv1a32(canonical, 0x9e3779b9).toString(16).padStart(8, '0');
  return `${a}${b}`;
}

function labelsFor(fpIndex) {
  const spec = ALERT_SPECS[fpIndex % ALERT_SPECS.length];
  const identity = `k6-load-${RUN_ID}-${fpIndex}`;
  const labels = Object.assign(
    { alertname: spec.alertname, severity: spec.severity },
    spec.identity(RUN_ID, fpIndex),
    { run: RUN_ID },
  );
  const sorted = {};
  for (const k of Object.keys(labels).sort()) sorted[k] = labels[k];
  return { spec, identity, labels: sorted };
}

// Build the exact webhook body for unique event j. All values are
// deterministic, so a redelivery of the same unique event produces a
// byte-identical body and therefore the same deterministic event_id.
function buildPayload(j) {
  const fpIndex = j % UNIQUE_FINGERPRINTS;
  const seq = Math.floor(j / UNIQUE_FINGERPRINTS);
  const { spec, identity, labels } = labelsFor(fpIndex);
  const startsAt = new Date(WINDOW_BASE_MS + seq);
  const endsAt = new Date(WINDOW_BASE_MS + WINDOW_SECONDS * 1000);
  const summary = spec.summary(identity);
  const description = spec.description(identity);
  const groupLabels = { alertname: spec.alertname };
  for (const key of ['namespace', 'pod']) if (labels[key]) groupLabels[key] = labels[key];
  return {
    version: '4',
    groupKey: `{}/{alertname="${spec.alertname}"}:{${Object.keys(groupLabels).sort().map((k) => `${k}="${groupLabels[k]}"`).join(', ')}}`,
    truncatedAlerts: 0,
    status: 'firing',
    receiver: 'webhook',
    groupLabels,
    commonLabels: labels,
    commonAnnotations: { summary, description },
    externalURL: 'http://monitoring-kube-prometheus-alertmanager.monitoring:9093',
    alerts: [
      {
        status: 'firing',
        labels,
        annotations: { summary, description },
        startsAt: startsAt.toISOString(),
        endsAt: endsAt.toISOString(),
        generatorURL: `http://monitoring-kube-prometheus-prometheus.monitoring:9090/graph?g0.expr=${encodeURIComponent(spec.expr)}&g0.tab=1`,
        fingerprint: hexFingerprint(labels),
      },
    ],
  };
}

const UNIQUE_PAYLOADS = [];
for (let j = 0; j < UNIQUE_EVENTS; j++) UNIQUE_PAYLOADS.push(JSON.stringify(buildPayload(j)));

// Deterministic schedule: unique events in order, with DUPLICATES redeliveries
// spread evenly through the run. Duplicate k targets unique event k, which was
// dispatched earlier (the even spacing guarantees it for DUPLICATES <= unique
// events); the payload is reused byte-for-byte.
function buildSchedule() {
  const dupAt = new Map();
  for (let k = 0; k < DUPLICATES; k++) {
    const slot = Math.floor(((k + 1) * TOTAL_EVENTS) / (DUPLICATES + 1));
    if (dupAt.has(slot)) throw new Error(`duplicate slot collision at ${slot}`);
    dupAt.set(slot, k);
  }
  const schedule = [];
  let uniqueIndex = 0;
  let dupsBefore = 0;
  for (let slot = 0; slot < TOTAL_EVENTS; slot++) {
    if (dupAt.has(slot)) {
      const target = dupAt.get(slot);
      if (target >= uniqueIndex) {
        throw new Error(`duplicate at slot ${slot} targets unsent unique event ${target}`);
      }
      schedule.push({ duplicate: true, uniqueIndex: target, slot });
      dupsBefore++;
    } else {
      schedule.push({ duplicate: false, uniqueIndex: uniqueIndex, slot });
      uniqueIndex++;
    }
  }
  if (uniqueIndex !== UNIQUE_EVENTS) throw new Error(`schedule built ${uniqueIndex} unique events, expected ${UNIQUE_EVENTS}`);
  if (dupsBefore !== DUPLICATES) throw new Error(`schedule built ${dupsBefore} duplicates, expected ${DUPLICATES}`);
  return schedule;
}

const SCHEDULE = buildSchedule();

// ---------------------------------------------------------------------------
// k6 metrics
// ---------------------------------------------------------------------------
const eventsOffered = new Counter('events_offered');
const eventsSent = new Counter('events_sent');
const eventsAccepted = new Counter('events_accepted');
const eventsIgnored = new Counter('events_ignored');
const eventsNetworkErrors = new Counter('events_network_errors');
const duplicateDeliveriesPlanned = new Counter('duplicate_deliveries_planned');
const gateway2xx = new Counter('gateway_2xx');
const gateway503 = new Counter('gateway_503');
const gateway4xx = new Counter('gateway_4xx');
const gatewayOther = new Counter('gateway_other');
const webhookLatency = new Trend('webhook_latency_ms', true);

export const options = {
  scenarios: {
    gateway_webhook: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: `${DURATION_SECONDS}s`,
      preAllocatedVUs: Math.max(4, Math.min(40, RATE * 2)),
      maxVUs: Math.max(8, Math.min(80, RATE * 4)),
      gracefulStop: '10s',
      tags: { scenario: 'gateway_webhook' },
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500', 'p(99)<1000'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)'],
};

export default function gatewayLoad() {
  // k6 can schedule one extra iteration at the duration boundary; ignore it
  // so the sent/offered counts match TOTAL_EVENTS exactly.
  const iteration = exec.scenario.iterationInTest;
  if (iteration >= TOTAL_EVENTS) return;

  const slot = SCHEDULE[iteration];
  const kind = slot.duplicate ? 'duplicate' : 'unique';
  const payload = UNIQUE_PAYLOADS[slot.uniqueIndex];

  eventsOffered.add(1);
  if (slot.duplicate) duplicateDeliveriesPlanned.add(1);

  const started = Date.now();
  const res = http.post(`${GATEWAY_URL}${WEBHOOK_PATH}`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: REQUEST_TIMEOUT,
    tags: { name: 'POST /webhook', event_kind: kind, run_id: RUN_ID },
  });
  const elapsedMs = Date.now() - started;
  webhookLatency.add(elapsedMs, { event_kind: kind });

  if (res.status === 0) {
    eventsNetworkErrors.add(1);
  } else {
    eventsSent.add(1);
  }

  if (res.status >= 200 && res.status < 300) gateway2xx.add(1);
  else if (res.status === 503) gateway503.add(1);
  else if (res.status >= 400 && res.status < 500) gateway4xx.add(1);
  else if (res.status !== 0) gatewayOther.add(1);

  let accepted = 0;
  let ignored = 0;
  if (res.status !== 0 && res.body) {
    try {
      // k6 Response has .json() (res.body is the raw string).
      const body = res.json();
      accepted = Number(body.accepted) || 0;
      ignored = Number(body.ignored) || 0;
    } catch (err) {
      accepted = 0;
    }
  }
  eventsAccepted.add(accepted);
  if (ignored > 0) eventsIgnored.add(ignored);

  check(res, {
    'status is 2xx': (r) => r.status >= 200 && r.status < 300,
    'accepted == 1': () => accepted === 1,
    'response under 1000ms': () => elapsedMs < 1000,
  });
}
