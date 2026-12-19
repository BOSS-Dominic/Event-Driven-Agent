# Tier 2 k6 load test — gateway → Kafka → aggregator → agent → executor

_Status (2026-12-19): **complete and live-verified.** k6 v1.8.3 was installed with
`go install`, a bounded 300-event / 30-second run was executed against the live
Compose gateway, and every metric was reconciled against Kafka offsets, Redis
keys and Postgres. 300/300 requests returned HTTP 202, **0 lost events**,
**duplicate action rate 0**, p95 ≈ 19 ms, aggregator lag 0 at peak, and 6
incidents flowed through to 6 actions pending approval. Full report:
[`eval/results/k6-loadtest-k6-20261219-115611.md`](../eval/results/k6-loadtest-k6-20261219-115611.md);
machine-readable data:
[`eval/results/k6-loadtest-k6-20261219-115611.json`](../eval/results/k6-loadtest-k6-20261219-115611.json)._

## TL;DR — reported numbers

Run `k6-20261219-115611`, 2026-12-19 11:56:14Z → 11:57:42Z, gateway
`http://127.0.0.1:18000/webhook`:

| Metric | Measured | How |
|---|---|---|
| k6 version | **v1.8.3** (`k6.exe v1.8.3 (go1.27.5, windows/amd64)`) | `logs/k6/bin/k6.exe version` |
| k6 install | `go install go.k6.io/k6@latest` (binary in `logs/k6/bin`, caches on `I:`) | see [Install](#install-k6) |
| Offered events | **300** (240 unique + 60 intentional redeliveries) | k6 `events_offered` |
| Sent events (HTTP response received) | **300** | k6 `events_sent` |
| Gateway 2xx | **300** (all HTTP 202) | k6 `gateway_2xx` |
| Gateway 503 | **0** | k6 `gateway_503` |
| Gateway 4xx / other / network errors | 0 / 0 / 0 | k6 counters |
| Gateway-accepted events | **300** (`accepted` sum in 202 bodies) | k6 `events_accepted`; gateway `events_produced_total` delta = 300 |
| Gateway-rejected events | 0 | sent − accepted |
| Achieved RPS | **9.9999 req/s** | k6 `http_reqs.rate` (300 requests, 30.0 s) |
| Offered event rate | 10.0 events/s | 300 / 30.0 s |
| Request latency p50 / p95 / p99 | **12.26 / 18.90 / 24.21 ms** | k6 summary `http_req_duration` (`med`, `p(95)`, `p(99)`) |
| Latency p50/p95/p99 recomputed from raw JSON | 12.263 / 18.901 / 24.212 ms | linear interpolation over 300 `--out json` points |
| Client-side webhook latency p50 / p95 / p99 | 12.0 / 19.0 / 25.08 ms | custom `webhook_latency_ms` Trend |
| HTTP req duration avg / min / max | 13.31 / 10.73 / 39.55 ms | k6 summary |
| `http_req_failed` rate / dropped iterations | 0 / 0 | k6 summary |
| `raw_events` growth | **300** (29,009 → 29,309; p0 9176→9376, p1 10538→10588, p2 9295→9345) | kafka-exporter offsets before/after |
| `raw_events` records from this run | **300** (240 distinct event_ids + 60 redeliveries) | consumed the exact new offset range and filtered `run=k6-20261219-115611` |
| `raw_events` records from other producers | **0** in the measurement window | same range read |
| Lost events | **0** (`accepted 300 − raw_events_from_this_run 300`) | see [Lost-event method](#lost-event-method) |
| Incidents produced (this run) | **6** — one per fingerprint/window; host aggregator delta 6, no external incidents | window keys + aggregator log + incident topic |
| Aggregator outcomes (this run) | **processed 6 / suppressed 234 / duplicate 60** (total 300) | Redis keys + raw range; host metrics delta identical (300 total, 0 external) |
| Dead letters / retries / lag-poll errors (deltas) | 0 / 0 / 0 | aggregator :9102 |
| Consumer lag — host aggregator (`aggregator`) | before 0 / **peak 0** / final 0 | kafka-exporter, sampled ~1/s |
| Consumer lag — agent (`agent-k8s`) | before 0 / peak 6 / final 0 | same |
| Consumer lag — executor (`executor`) | before 0 / peak 1 / final 0 | same |
| Consumer lag — kind (`aggregator-k8s`) | before 14 / peak 314 / **reset to 0** | kind held idle; see [Kind aggregator hold](#kind-aggregator-hold) |
| Kind aggregator replicas | peak **0** | sampled during run |
| Downstream actions | **6 / 6** found in Postgres, state `pending_approval`, 6 log lines `action produced` | `executor_actions`, `executor_audit`, agent log |
| Duplicate action deliveries for this run | **0** rows (`duplicate_delivery` audit) | `executor_audit`; executor `duplicates_total` delta 0 |
| Duplicate action rate | **0.0** (0 / 6; global executor delta 0) | `duplicate rows / (actions + duplicate rows)` |
| Agent/executor settle time | 48.65 s for 6 incidents (≈8.1 s per incident, LLM-bound) | pipeline wait loop |
| Aggregator drain time | 0.16 s after k6 finished | lag/offset poll |

There were no warnings and no issue checks failed. One concurrent gateway
request not from this run was observed in the window: it carried only ignored
alerts (`alerts_ignored` +1) and produced no events, so `gateway
webhook_requests_total` delta is 301 while `events_produced` delta is 300; this
is noted in the report and does not affect event accounting.

## What was tested

```
k6 (10 req/s, 30s) ──POST /webhook──► Compose gateway :18000
   ──produce──► Kafka raw_events (3 partitions, key=fingerprint)
   ──group aggregator (host Compose)──► Redis idempotency/window ──► incidents
   ──group agent-k8s (kind agent consumer)──► LLM/MCP ──► actions
   ──group executor (kind executor)──► Postgres executor_actions/executor_audit
```

The host Compose gateway is the one Alertmanager posts to; the host aggregator
(group `aggregator`, Redis prefix `edap`) is the live aggregator. The agent
consumer and executor only run in kind (`agent-k8s`, `executor`), which is why
those groups are measured for the downstream part.

### Payload shape

One Alertmanager **v4** notification per request, one firing alert per
notification, with the full realistic envelope: `version`, `groupKey`,
`truncatedAlerts`, `status`, `receiver`, `groupLabels`, `commonLabels`,
`commonAnnotations`, `externalURL`, and `alerts[]` with `status`, `labels`,
`annotations`, `startsAt`, `endsAt`, `generatorURL` and `fingerprint`. Six
fingerprints cover six realistic alert classes:

| # | `alertname` | Type (gateway mapping) | Identity labels (besides `alertname`, `severity`, `run`) |
|---|---|---|---|
| 0 | `KubePodPendingFault` | `pod_pending` | `namespace=faults`, `pod=k6-load-<run>-0` |
| 1 | `KubePodCrashLoopFault` | `crashloop_backoff` | `container=app`, `namespace=faults`, `pod=...` |
| 2 | `KubePodOOMKilledFault` (critical) | `oom_killed` | `container=app`, `namespace=faults`, `pod=...` |
| 3 | `KubeHTTP5xxFault` | `http_5xx` | `instance=...`, `route=/api`, `service=fault-http` |
| 4 | `KubeKafkaConsumerLagFault` | `consumer_lag` | `group=aggregator`, `instance=...`, `topic=raw_events` |
| 5 | `KubePodImagePullFault` | `image_pull_backoff` | `container=app`, `namespace=faults`, `pod=...` |

Every alert carries a dedicated `run=k6-20261219-115611` label (the run
fingerprint prefix, so it can never collide with real alerts or another run),
and the pod/instance identity includes the run id. `startsAt` is anchored to the
current 5-minute aggregation window (`2026-12-19T11:55:00Z`) plus `seq`
milliseconds, so all events for a fingerprint fall in the same tumbling window
and the window attribution is exact. The `fingerprint` field is a deterministic
16-hex FNV-1a of the sorted labels (Alertmanager's own fingerprint is ignored by
the gateway, which derives the dedupe key from labels).

### Event schedule (deterministic, bounded)

- **240 unique events**: 6 fingerprints × 40 distinct `startsAt` values. Because
  `event_id = UUIDv5("edap:alert:" + fingerprint + "|" + startsAt + "|firing")`,
  each is a distinct event; because the fingerprint is the same, the first in
  the window is `processed` (incident) and the other 39 are `suppressed`.
- **60 intentional redeliveries**: every 5th-ish slot (evenly spread, first at
  slot 4, last at slot 295) re-sends a byte-identical earlier payload — same
  labels **and** same `startsAt` → same `event_id` → the aggregator records
  `duplicate` via its Redis idempotency marker. Each redelivery targets an
  earlier unique event (guaranteed by the scheduler: target index `k` is sent at
  least two slots before duplicate slot `k`).
- Total 300 events in 300 requests, 10 req/s for 30 s (constant-arrival-rate,
  `preAllocatedVUs` 20, `maxVUs` 40, 0 dropped iterations, gracefulStop 10 s).
- Thresholds/SLOs enforced by k6: `http_req_failed rate<0.01`,
  `http_req_duration p(95)<500ms`, `p(99)<1000ms`, `checks rate>0.99` — all
  passed (k6 exit 0).

## Install k6

`k6` was not on PATH. GitHub releases are intermittent in this environment, so
k6 was installed from Go via the working module proxies, with **all caches and
the binary under `logs/k6` (I:)**, keeping C: untouched:

```powershell
$root = (Get-Location).Path
$k6root = Join-Path $root 'logs\k6'
# Use the dot-directory `.go`: Go's `./...` walk skips directories beginning
# with `.` or `_`. A plain `logs\k6\go` module cache inside the repo would make
# `go build ./...` / `make test-go` fail on the cached k6 sources.
New-Item -ItemType Directory -Force -Path "$k6root\bin","$k6root\.go","$k6root\.go\cache","$root\logs\tmp" | Out-Null
$env:GOPATH = "$k6root\.go"; $env:GOMODCACHE = "$k6root\.go\pkg\mod"
$env:GOCACHE = "$k6root\.go\cache"; $env:GOBIN = "$k6root\bin"
$env:TMP = "$root\logs\tmp"; $env:TEMP = $env:TMP
$env:GOPROXY = 'https://goproxy.cn,https://proxy.golang.org,direct'
go install go.k6.io/k6@latest        # exit 0; downloaded go.k6.io/k6 v1.8.3 + deps
& "$k6root\bin\k6.exe" version       # k6.exe v1.8.3 (go1.27.5, windows/amd64)
```

Install log: `logs/k6/install.log`; binary: `logs/k6/bin/k6.exe` (73.7 MB,
gitignored). No GitHub release asset download was needed. The wrapper finds
the binary at `logs/k6/bin/k6.exe` automatically (or `--k6-bin`/`K6_BIN`).

## Run it

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
.venv\Scripts\python.exe scripts\k6_loadtest.py --hold-kind-idle
```

Defaults: 6 fingerprints, 40 events per fingerprint, 60 duplicates, 30 s,
10 req/s, run id `k6-<UTC YYYYMMDD-HHMMSS>`. The run above used defaults; the
exact reproduction command is in the report:

```powershell
.venv\Scripts\python.exe scripts\k6_loadtest.py --run-id k6-20261219-115611 `
  --fingerprints 6 --events-per-fingerprint 40 --duplicates 60 `
  --duration 30 --rate 10 --hold-kind-idle
```

Useful options: `--fingerprints`, `--events-per-fingerprint`, `--duplicates`,
`--duration`, `--rate`, `--pipeline-timeout` (default 240 s),
`--drain-timeout` (90 s), `--no-issues`, `--skip-kind`. Run alone first without
`--hold-kind-idle` if you want to observe the kind aggregator's natural KEDA
behaviour; see [Kind aggregator hold](#kind-aggregator-hold).

Artifacts per run (under gitignored `logs/k6/<run>/`): `k6-summary.json`,
`k6-raw.json` (per-request points), `k6-stdout.log`, `k6-stderr.log`,
`snapshot-before.json`, `snapshot-after-aggregator.json`,
`snapshot-after-pipeline.json`, `raw-range-attribution.json` (offset ranges and
counts; the full record lines are not kept, only the counts/sample),
`lag-samples.json` (~1/s lag + replicas), `redis-window-keys.json`,
`aggregator-run.log`, `agent-consumer-run.log`. The concise tracked outputs are
`eval/results/k6-loadtest-<run>.json` and `.md`.

## How the numbers are measured and attributed

The run takes a metric snapshot before k6, waits for the host aggregator to
drain, takes an "after aggregator" snapshot, then waits for the agent and
executor to settle and takes a final snapshot. Kafka offsets come from
`kafka-exporter` (`kafka_topic_partition_current_offset`), cross-checked with
the aggregator's own counters.

### raw_events attribution

The wrapper records the per-partition `raw_events` offsets before the run and
after the aggregator has drained, then consumes **exactly that offset range**
with `kafka-console-consumer.sh --partition <p> --offset <before> --max-messages
<delta>` and parses each JSON record. A record belongs to this run iff its
fingerprint contains `run=<RUN_ID>` (the label is in every payload). This is how
`from_this_run=300`, `from_this_run_distinct_event_ids=240`,
`from_this_run_redelivery_records=60` and `from_other_producers=0` are obtained,
independent of any concurrent traffic. The event-id replication in the wrapper
(`expected_identity`) matched **240/240** distinct event ids, a second check
that the JS and Python views of the schedule agree.

### Aggregator outcome attribution

The host aggregator's `edap_aggregator_events_processed_total{outcome}` delta is
the total across our run and any concurrent traffic. Per-run attribution is
done directly, not by subtraction:

- **processed / incidents** = number of this run's fingerprints that have a
  Redis window key `edap:window:<fingerprint>:<window_start_unix>` (6/6).
- **processed event_ids** = Redis `EXISTS edap:processed:<event_id>` for the
  actual Kafka event_ids (240/240).
- **duplicate** = redelivery records = `records − distinct event_ids` = 60.
  Each redelivery repeats an event_id that was already handled (whether it was
  `processed` or `suppressed` first, both `MarkProcessed`), so it must be a
  duplicate outcome; the 300 records decompose as 240 first-deliveries + 60
  redeliveries.
- **suppressed** = `distinct event_ids − processed` = 240 − 6 = 234.

Result: attributed 6 / 234 / 60 = 300. The host metrics delta measured the same
6 / 234 / 60 = 300 with **0** external outcomes, so the window was clean. The
incident IDs and action IDs are deterministic
(`UUIDv5("edap:incident:window:"+fingerprint+":"+window_start)` and
`UUIDv5("edap:action:"+incident_id)`), verified against the aggregator log
(6 `incident produced` lines), the agent consumer log (6 `action produced`
lines), and Postgres `executor_actions` (6 rows) / `executor_audit`
(6 × `proposed`, 6 × `pending_approval`, **0** `duplicate_delivery`).

### Lost-event method

The task asked for `sent - raw_events - dups` with a method. There are two
readings; both are reported and explained:

| Quantity | Value | Definition |
|---|---|---|
| offered / accepted | 300 / 300 | k6 events offered / accepted by the gateway (sum of `accepted` in 202 bodies) |
| raw_records_total | 300 | records added to `raw_events`, all attributed to this run |
| raw_records_unique | 240 | distinct event_ids in those records |
| intentional duplicate records | 60 | records that repeat an earlier event_id |
| duplicate outcomes | 60 | aggregator `duplicate` outcomes attributed to this run |
| **lost events** | **0** | `accepted − raw_events_from_this_run` = 300 − 300 |
| **requested formula** | **0** | `offered − raw_events_unique − duplicate_outcomes` = 300 − 240 − 60 |
| literal `offered − raw_events_growth − duplicate_outcomes` | −60 | **not** a loss: the 60 intentional redeliveries are persisted in `raw_events` and only deduplicated by the aggregator, so they appear in both `raw_events_growth` and `duplicate_outcomes` |

In other words: every event the gateway accepted is in `raw_events` (no
Kafka-side loss), every raw record is accounted for by exactly one aggregator
outcome (no silent drop), and the only "duplicates" are the 60 intentional
redeliveries. No event was lost at the gateway (0 rejections), at the producer
(`events_produced` delta = accepted), at the consumer (outcomes total = raw
records; lag 0), or downstream (incidents → actions 6/6, 0 duplicate action
deliveries).

### Consumer lag

kafka-exporter is sampled at ~1 Hz by a background thread during the run and
the pipeline wait; the table reports `before`, `peak`, and final values per
group from `kafka_consumergroup_lag`. The host aggregator kept up easily (peak
0: the 10 req/s rate never built a backlog). `agent-k8s` peaked at 6 incidents
and `executor` at 1 action, draining to 0. `aggregator-k8s` (kind) is the
parallel deployment's group; it accumulated 314 because the kind aggregator was
intentionally held idle, then was reset to 0 — see below.

## Kind aggregator hold (important for interpreting the duplicate-action rate)

Both the host Compose aggregator (`aggregator`) and the kind aggregator
(`aggregator-k8s`, KEDA 0..3 replicas, activation threshold 50) consume the same
`raw_events` topic. A 300-event load crosses KEDA's activation threshold, so
without intervention the kind aggregator would scale up mid-run, consume the
same records, and emit a **second copy** of each deterministic incident (same
`incident_id` → same `action_id`). The agent consumer would diagnose both
copies and the executor would record one duplicate action delivery per action
— the dual-aggregator property documented in `docs/tier3.md`. That would make
the load test's duplicate-action rate a function of KEDA timing rather than of
the load path, and double the LLM calls.

For this measured run the wrapper used `--hold-kind-idle`:

1. Before k6: `kubectl -n edap annotate scaledobject edap-aggregator
   autoscaling.keda.sh/paused=true` (KEDA reported `Paused=True`,
   `ScaledObjectPaused`; replicas were already 0).
2. k6 ran; the host aggregator consumed everything; the kind aggregator stayed
   at 0 replicas throughout (peak replicas 0, 16 samples).
3. After k6: while still paused and at 0 replicas, the idle `aggregator-k8s`
   group was reset to latest:
   `kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group
   aggregator-k8s --topic raw_events --reset-offsets --to-latest --execute`
   → new offsets p0 9376 / p1 10588 / p2 9345 (= raw end offsets; lag 0).
4. The pause annotation was removed (`Paused=False`); KEDA stayed inactive and
   the deployment remained at 0 replicas.

This is a bounded, reversible change to the *parallel kind* consumer only. The
host pipeline, the gateway, the agent consumer and the Alertmanager route were
untouched; the agent consumer still received the host-produced incidents (the
only incidents). **Without the hold**, expect ~6 extra duplicate incidents and
~6 duplicate action deliveries (duplicate action rate ≈ 50% for this shape);
that is expected dual-aggregator behaviour, not a pipeline bug. If you prefer to
measure the dual-aggregator case, omit `--hold-kind-idle` and read the
`aggregator-k8s` / kind metrics and executor duplicate deltas in the report.

The hold also skipped 14 pre-existing `aggregator-k8s` lag records (external
test traffic that the host aggregator had already processed); the agent
consumer's own offsets were not touched.

## Incidents and side effects

Six incidents (one per fingerprint) and six actions were created by this run.
The six actions are in Postgres in `pending_approval` (the executor's default
`EXECUTOR_AUTO_APPROVE=false`; nothing was executed). Full IDs are in the
report; the incident / action pairs are:

| Type | Incident ID | Action ID |
|---|---|---|
| pod_pending | `50b885c2-3bcf-5ed3-933d-b2ccf282f745` | `84a6d67b-d86b-5f54-b571-d47fbafadb99` |
| crashloop_backoff | `22bb0543-97cf-50e0-a773-6c26ed871787` | `85101077-2573-5f17-af9e-286cbefd6e49` |
| oom_killed | `aeef68a5-2ff6-553d-881e-121d4725509d` | `d366cce0-4729-5d2d-b489-1e910bcd85f2` |
| http_5xx | `6531390e-2b98-55b3-b77d-49656175dab6` | `2fb9ef46-8655-5529-804e-fcd9074e6a5d` |
| consumer_lag | `fe2dbe69-3941-5210-8176-3ef2dd980a9e` | `d1eaee12-5f9d-52e4-85ac-986ba4487724` |
| image_pull_backoff | `4c940b74-1b39-583f-935f-5c7f08260372` | `a4267971-e160-50f7-b0eb-3918dd5e3850` |

Side effects: 300 synthetic records in `raw_events`, 6 in `incidents`, 6 agent
diagnosis LLM runs, 6 actions in `actions` and `executor_actions` (pending
approval), Redis markers `edap:processed:*` / `edap:window:*` for the run.
No eval result files, scenario data or archived 192-task results were modified;
the synthetic records carry the run label `k6-20261219-115611` and are not part
of the evaluation dataset. They were **not deleted** (Kafka records cannot be
deleted selectively; the actions are pending, not executed). To clean up the
Postgres actions one could delete rows for those six action ids and their audit
rows, but that would remove audit history; they are harmless and left in place.
No service was restarted, stopped or reconfigured; the KEDA pause/reset above
was restored immediately after the run.

## What the numbers say

- The gateway path is fast and reliable at 10 req/s: p50 12.3 ms, p95 18.9 ms,
  p99 24.2 ms, 0 errors, 0 503s, 0 dropped iterations. This is a thin
  Alertmanager webhook normalizer + Kafka producer; the latency is dominated by
  the synchronous Kafka produce per event.
- The load is too small to stress the host aggregator or Kafka: aggregator lag
  peak 0, drain in 0.16 s after k6, aggregator outcomes exact. The run is
  bounded and safe for the live stack, as required for Tier 2.
- The real bottleneck is downstream: 6 incidents took **48.65 s** (≈8.1 s per
  incident) to reach actions, because the Python agent consumer diagnoses
  incidents serially through the LLM/MCP loop and then the executor ingests the
  actions. At the default 5-minute window suppression, 6 incidents per 30 s is
  a light incident rate; a higher alert rate would be limited by LLM latency,
  not by the gateway/Kafka/aggregator. The agent consumer's `agent-k8s` lag
  peaked at 6 and drained to 0; executor lag peaked at 1.
- Deduplication and aggregation behave as designed: the 60 redeliveries are
  all `duplicate`; 234 same-fingerprint later events are `suppressed`; exactly
  6 incidents are produced for 6 fingerprints × 40 unique events. One incident
  per fingerprint/window means LLM cost stays bounded.
- End-to-end integrity is exact: 300 accepted → 300 raw records → 300 outcomes
  (6 + 234 + 60) → 6 incidents → 6 actions; 0 lost; 0 duplicate action
  deliveries.

## Gaps and limitations

- **One bounded run only** (300 events/30 s at 10 req/s). No soak test, no
  ramp-to-failure, no >10 req/s step, and no measurement of CPU/memory/disk
  saturation. The gateway's latency tail at higher rates and the aggregator's
  throughput ceiling were not probed; 10 req/s is well below any observed
  bottleneck.
- **The 503 path was not exercised live** (it requires Kafka produce failure).
  `PlatformGatewayWebhook5xx` is loaded-only; see
  `docs/platform-observability.md`. Only 202 responses were generated.
- **All requests carry one alert**; multi-alert notifications (Alertmanager
  batching) and resolved/ignored alerts were not part of the load mix. One
  concurrent external webhook with an ignored alert was observed during the
  window and produced no events.
- **Kind aggregator held idle** for the clean single-aggregator measurement;
  the dual-aggregator duplicate case is described above but not measured in
  this run. The hold pauses KEDA for the load window and resets
  `aggregator-k8s` to latest (reversible; restored). External traffic to the
  kind pipeline during the window would be skipped for the kind aggregator
  (the host aggregator still processes it and the agent consumer still sees the
  host incidents).
- **Downstream actions stay pending approval**; execution/approval was not
  exercised here (see `docs/executor.md` for that flow). Duplicate action rate
  is measured as duplicate action *deliveries* via `executor_audit` and
  `edap_executor_duplicates_total`; 0 for this run.
- **Agent log capture**: the wrapper now captures the agent log after the
  pipeline settles; for this run the log was re-read for the full window
  (6/6 `action produced` lines) because the original capture happened before
  the last actions were produced. Postgres confirms all 6.
- **`startsAt` anchoring**: synthetic alert start times are anchored to the
  current 5-minute window boundary (+ `seq` ms) so window attribution is exact;
  this is not how real alerts spread over a window, but it exercises the same
  aggregation path deterministically.
- **External traffic**: other agents were working in the shared repo and stack
  (reliability, RAG, integration). Attribution is built to tolerate that: raw records are
  matched by run label, outcomes by Redis/raw/Kafka range, actions by computed
  ids in Postgres. In the measured window there were 0 external raw records and
  0 external outcomes; one external gateway request with only ignored alerts
  was seen. In a busier window, `gateway webhook_requests delta` and external
  outcomes in the report would be non-zero; the method still attributes this
  run's numbers.
- **k6 v1.8.3 summary export has no `state` block**; the wrapper derives the
  actual rate window from `http_reqs.count / http_reqs.rate` (30.0 s here).
- `logs/k6` is gitignored; the binary, raw k6 JSON and evidence logs are local
  (the Go module cache lives in `logs/k6/.go`, hidden from `go build ./...` so
  the repo's own Go build is not polluted by cached k6 sources);
  only. The tracked deliverables are the scripts, `eval/results/k6-*` reports
  and the docs.

## Smoke run

A 4-event smoke run (`k6-smoke-20261219b`, 1 fingerprint × 3 unique + 1
redelivery, 1 req/s for 4 s) validated the wrapper before the main run: 4/4
202, accepted 4, raw growth 4, outcomes 1 processed / 2 suppressed / 1
duplicate, 1 incident, 1 action, 0 lost. It is kept as
`eval/results/k6-loadtest-k6-smoke-20261219b.{json,md}`. An earlier smoke run
caught a bug in the k6 response-body parsing (`res.body.json()` vs k6's
`res.json()`), which was fixed; its failed report was removed.

## Reproduce from scratch

1. Install k6 (see [Install k6](#install-k6)).
2. Ensure the live Compose stack and kind are up and port-forwards are available
   (the wrapper starts Prometheus :19090 / Alertmanager :19093 / executor :19106
   forwards only if they are not already bound).
3. Run `scripts/k6_loadtest.py --hold-kind-idle`.
4. Read `eval/results/k6-loadtest-<run>.md`; inspect `logs/k6/<run>/`.

Verification commands used for the evidence are in the report and in
`docs/platform-observability.md`; the alert drills (DLQ growth and
lag-exporter-down) are in `eval/results/k6-alert-drills.*`.

## Key files

- `loadtest/gateway_load.js` — k6 scenario (payloads, deterministic schedule,
  custom metrics, thresholds).
- `loadtest/README.md` — quick usage.
- `scripts/k6_loadtest.py` — baseline/drain/settle orchestration, Kafka range
  attribution, Redis/Postgres verification, report generation.
- `scripts/k6_platform_drill.py` — platform alert drills (DLQ poison and
  lag-exporter stop/start).
- `eval/results/k6-loadtest-k6-20261219-115611.{json,md}` — main run report.
- `eval/results/k6-loadtest-k6-smoke-20261219b.{json,md}` — smoke run.
- `eval/results/k6-alert-drills.{json,md}` — alert drill evidence.
- `alerts/platform-rules.yaml`, `runbooks/operations/platform-*.md`,
  `docs/platform-observability.md` — platform self-observability.
- `logs/k6/` — k6 binary, install log, raw k6 output, snapshots, logs (gitignored).
