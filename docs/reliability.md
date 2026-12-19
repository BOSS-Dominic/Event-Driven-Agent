# Reliability tests and DLQ replay tool

Status: implemented and verified 2026-12-19. This closes the roadmap item
"reliability tests (kill consumer, duplicate delivery, replay); DLQ replay
tool" with real Kafka/Redis evidence and a usable operator CLI.

| Item | Result |
|---|---|
| Full suite (A kill/restart, B duplicates, C replay after committed offsets, D poison->DLQ->replay) | **PASS**, 331/331 checks, 4/4 scenarios |
| Canonical run | `20261219T121419Z-7a3f`, 2026-12-19T12:14:19Z -> 12:16:03Z (104.2 s) |
| Replay unit tests (`internal/replay`) | 18 tests + 3 subtests, all pass; `go vet` clean |
| Raw events lost in kill/restart test | **0 of 120** (120 raw, 120 incidents, 120 distinct incident ids, 0 duplicate rows) |
| Duplicate delivery (same event_id x3, same fingerprint x3) | 2 processed / **2 duplicate** / **2 suppressed**; 2 incidents |
| Re-delivery after restart with committed offsets | 1 duplicate, 0 new incidents; idle restart reads nothing |
| Poison -> dead_letter -> dlq-replay -> incident | 2 poison + 1 retry-exhausted DLQ records -> 9 incidents across 5 replays (3 windows), DLQ unchanged at 3 |
| Cleanup | dedicated topics/groups/Redis prefix gone; metrics port released; no test processes left |
| Live isolation (final run) | live `aggregator` group and live topics byte-for-byte identical before/after; no suite records in live topics or live Redis keys |

Evidence (gitignored): `logs/reliability/20261219T121419Z-7a3f/` with
`results.json`, `run.log`, `commands.log`, `summary.txt`, per-process
`aggregator-*.log`, `dlq-replay-*.out` / `.err`; a copy of the latest results is
`logs/reliability/summary-latest.json`; `go test -v` output is
`logs/reliability/go-tests.log`.

## Deliverables

| Path | Purpose |
|---|---|
| `internal/replay/replay.go` | I/O-agnostic replay engine: DLQ unwrap, repair/synthetic policy, new identity, provenance metadata, exact counting, fail-fast Run loop. |
| `internal/replay/replay_test.go` | 18 unit tests with fake Fetcher/Producer (no Kafka/Redis): valid/repaired/synthetic payloads, envelope fallback, repair-disabled skips, unique IDs, dry-run, requeue, repeated replay, limits, produce/fetch failures, cancellation. |
| `cmd/dlq-replay/main.go` | Operator CLI: partition-direct backlog snapshot (no consumer group, no commits), flags, JSON summary on stdout, slog JSON on stderr. |
| `scripts/reliability/run_reliability.py` | End-to-end reliability suite (aiokafka + `bin/aggregator.exe` + `bin/dlq-replay.exe` + Kafka/Redis CLI evidence). |
| `scripts/reliability/run.ps1` | PowerShell entry point (Windows PowerShell 5.1; `pwsh` is not installed in this environment). Sets Go PATH, `GOCACHE`/`TMP`/`TEMP` under `logs\tmp`, `NO_PROXY`. |
| `scripts/dlq-replay.ps1` | Convenience wrapper for `bin\dlq-replay.exe` (read-only by default; `-Requeue` publishes). |

No existing `cmd/gateway`, `cmd/aggregator`, `cmd/executor`, Python, eval,
alert, Helm or Grafana code was changed; `go.mod`/`go.sum` are unchanged (the
tool uses existing dependencies). `deploy/compose.yml` was not modified.

## Isolation model

The suite must never touch the live pipeline (`aggregator` group, `edap` kind
release, 192-task eval data), so it runs its own stack:

| Resource | Dedicated value | Live value (untouched) |
|---|---|---|
| Topics | `reliability_raw` (3 partitions), `reliability_incidents` (3), `reliability_dlq` (1) | `raw_events`, `incidents`, `dead_letter`, `actions` |
| Consumer groups | `reliability-agg-kill`, `reliability-agg-dup`, `reliability-agg-replay`, `reliability-agg-dlq` | `aggregator`, `eval-agg-*`, `agent-k8s`, ... |
| Redis prefix | `edap-reliability` (`edap-reliability:processed:*`, `edap-reliability:window:*`) | `edap`, `edap-eval-*` |
| Aggregator process | own `bin/aggregator.exe`, metrics `:9122` | `edap-aggregator-1` on `:9102` |
| DLQ replay | `bin/dlq-replay.exe` reading `reliability_dlq` -> `reliability_raw` | live `dead_letter` is never read or written by the suite |

`:9121` is **redis-exporter** in this environment and `:9102` is the live
aggregator, so the dedicated metrics port is `:9122` (configurable with
`--metrics-port`; the suite refuses to start if the port is occupied).

`validate_isolation()` refuses topic names that do not start with
`reliability`, live topic names, a Redis prefix other than
`edap-reliability*`, and live metrics ports. `reset_dedicated_state()` only
deletes the three dedicated topics, the four dedicated groups and the
`edap-reliability*` Redis prefix, then recreates the topics.

Live isolation is verified around every run:

1. Before/after snapshots of the live `aggregator` group (state, members,
   partition offsets), the four live topic end offsets, and live Redis
   (`DBSIZE`, `edap:*` key set).
2. Any live records added during the run are read and checked for suite markers
   (`rel-<run-id>-`, `reliability-test`, `dlq-replay`, `reliability_*` topics,
   dedicated groups) so drift can be attributed to external live traffic.
3. Checks are test-owned: the live `aggregator` group must stay healthy and
   caught up, live offsets must be **non-decreasing**, no suite record may appear
   in live `raw_events`/`dead_letter`, global `edap:*` Redis drift is recorded as
   background (TTL expiry + other live agents/drills), and **suite-owned** Redis
   state is verified by the dedicated prefix being empty after cleanup and no
   suite markers appearing under live `edap:*`.

### Background drift observed during development (not caused by the suite)

The live stack is shared and was active while this work was done. During an
earlier smoke iteration the live topics advanced by one external record:
`raw_events` partition 1 offset 10588, `event_id=platform-poison-20261219-120019`,
`source=platform_drill`, `type=poison`, produced 12:00:19Z; the live `aggregator`
dead-lettered it to `dead_letter` offset 0 with `consumer_group=aggregator`,
`attempts=0`, `error=event missing required fields: [occurred_at]`. Live
`actions` offsets also moved from `2/2/3` to `4/7/8` earlier in the session
(kind agent/executor/k6 residue). Global `edap:*` Redis counts drifted by a few
keys (TTL expiry and other live tools); none matched suite markers. In the
canonical full run (`20261219T121419Z-7a3f`) the before/after live snapshots
were identical (`diffs=[]`).

## Replay tool: `cmd/dlq-replay`

### What it does

`dlq-replay` reads the `dead_letter` backlog that exists when it starts and
re-injects each record as a **fresh** `raw_events` event:

- **New `event_id`** (`replay-<uuid>` by default) so the aggregator's per-event
  Redis idempotency marker for the original `event_id` cannot silently suppress
  the replay.
- **New `occurred_at`** = replay time (or `--occurred-at`), so the event lands
  in the current aggregation window instead of the old one. (`occurred_at` is
  the `Event` contract's equivalent of Alertmanager `startsAt`; the original is
  preserved under `payload._replay.original_occurred_at`.)
- **Preserved** for valid events: `fingerprint`, `source`, `type`, `severity`,
  `trace_id` and `payload`. The Kafka key stays the fingerprint, so ordering
  and window suppression semantics are unchanged.
- **Provenance** under `payload._replay`: `replay_id`, `replayed_at`,
  `dlq_topic`/`dlq_partition`/`dlq_offset` (the Kafka coordinates of the DLQ
  record itself), `dlq_key`, `source_topic`/`source_partition`/`source_offset`/
  `source_group` (from the `model.DeadLetter` envelope), `failed_at`, `error`,
  `attempts`, `original_event_id`, `original_occurred_at`,
  `envelope_fallback`, plus `repairs` / `original_payload` when repaired, or
  `original_raw` / `original_payload` for synthetic events.

The `dead_letter` topic is **never modified or committed** (no consumer group is
joined; each partition is read directly from its first offset to the high
watermark snapshotted at start). It remains an intact audit log and the same
backlog is replayed by every invocation, bounded by `--limit`.

Default mode is read-only. `--requeue` is required to publish; `--dry-run` is
the explicit spelling of the default and is mutually exclusive with `--requeue`.
The summary is one JSON object on stdout; per-record slog lines go to stderr.

### Poison / repair policy

A DLQ record is a `model.DeadLetter` envelope (identified by envelope markers
`source_topic`/`consumer_group`/`failed_at`/`error`; a raw event written straight
to the DLQ falls back to using the whole record as the payload). The original
payload is then treated as:

| Payload | `--repair=true` (default) | `--repair=false` |
|---|---|---|
| Valid `Event` | `kind=valid`; fields preserved; new id/time; no `original_payload` | same |
| JSON object missing/invalid Event fields | `kind=repaired`; fixes `schema_version`, `event_id`, `source`, `type`, `severity`, `fingerprint`, `occurred_at` as needed (defaults: schema `1.0`, source `dlq-replay`, type `Replay`, severity `warning`; fingerprint derived from payload); unknown extra fields are dropped; `original_payload` kept | `kind=skipped` (counted, nothing published) |
| Invalid JSON, non-object JSON | `kind=synthetic`; event `type=Replay`, severity `warning`, source `dlq-replay`, deterministic fingerprint `dlq-replay-<sha256(raw)[:8] hex>`; original bytes under `_replay.original_raw` (and `original_payload` if it is valid JSON) | `kind=skipped` |

Derived fingerprints are stable across replays of the same bytes, so repeated
replays of the same poison payload still hit window suppression inside one
window.

### Flags

```
-brokers string       comma-separated Kafka bootstrap servers (default $KAFKA_BOOTSTRAP or localhost:29092)
-dlq-topic string     dead_letter topic to read (default $DLQ_TOPIC or dead_letter)
-topic string         alias for -dlq-topic (the dead_letter topic to read)
-raw-topic string     raw_events topic to publish replayed events to (default $RAW_TOPIC or raw_events)
-dry-run              read, validate and report only; publish nothing (default when -requeue is not set)
-requeue              publish replayed events to -raw-topic
-limit int            maximum number of dead_letter records to read (0 = all present at start; counts skipped records too)
-repair               repair poison payloads (default true); -repair=false skips unreplayable records
-occurred-at string   RFC3339 occurred_at for replayed events (default: replay time)
```

`--limit` counts **read** records (including skipped ones). It was verified
against real Kafka: `--dry-run --limit 1` on a 3-record DLQ reads 1 and reports
`available: 3`, `planned: 1`, `limit_reached: true`.

### Examples

```powershell
# Build
$env:PATH = "C:\Users\19223\AppData\Local\Programs\GoToolchain\Go\bin;$env:PATH"
$env:GOCACHE = "$PWD\logs\tmp\gocache"; $env:TMP = "$PWD\logs\tmp"; $env:TEMP = $env:TMP
go build -trimpath -o bin\dlq-replay.exe ./cmd/dlq-replay

# Inspect the live dead_letter backlog without writing anything
.\bin\dlq-replay.exe --dlq-topic dead_letter --dry-run --limit 5

# Replay the live dead_letter backlog to raw_events (writes; run dry-run first)
.\bin\dlq-replay.exe --dlq-topic dead_letter --raw-topic raw_events --requeue

# Dedicated topic with a pinned occurred_at (moves replay into a chosen window)
.\bin\dlq-replay.exe --topic reliability_dlq --raw-topic reliability_raw --requeue --occurred-at 2026-01-02T00:05:01Z

# PowerShell wrapper (read-only by default; -Requeue publishes)
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dlq-replay.ps1 -DryRun -Limit 5
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dlq-replay.ps1 -DlqTopic reliability_dlq -RawTopic reliability_raw -Requeue
```

The live `dead_letter` topic currently has 1 record from the external platform
drill (see above); it was not replayed against live `raw_events` during this
task. It was inspected read-only with the tool (`--dry-run --limit 1`, saved in
`logs/reliability/cli-live-dry-run.log`): `available: 1`, `read: 1`,
`repaired: 1` (the original lacked `occurred_at`), `planned: 1`,
`produced: 0`, DLQ unchanged, with `original_event_id=platform-poison-20261219-120019`
and `repairs: ["occurred_at"]`. The same log shows `--dry-run --requeue`
rejected as mutually exclusive and the `scripts\dlq-replay.ps1` wrapper working.
The dedicated replay evidence is scenario D below.

### Unit tests

`go test -count=1 -v ./internal/replay/...` -> 18 tests (+3 subtests) pass in
0.86 s; `go vet` clean; `gofmt -l` clean. Fake `Fetcher`/`Producer` cover:
valid replay (new id/time, field preservation, `_replay` provenance), missing
severity/fingerprint repair + deterministic derived fingerprint, minimal event
repair, invalid JSON and non-object synthetic events, envelope fallback, repair
disabled skips, default ID uniqueness, dry-run counts and no producer use,
requeue publish order/keys/topic, repeated replay (new id, same fingerprint/key),
limits (below/equal/above backlog), produce failure and fetch failure abort with
partial summary, context cancellation.

## Reliability suite

Run everything (from the repo root; ~105 s):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\reliability\run.ps1
# or directly:
$env:NO_PROXY = "127.0.0.1,localhost"
.venv\Scripts\python.exe scripts\reliability\run_reliability.py
```

Useful options: `--skip-build`, `--only a,b,c,d`, `--metrics-port 9123`,
`--run-id <name>`, `--no-cleanup`, `--no-live-snapshot`, `--bootstrap`,
`--raw-topic`/`--incidents-topic`/`--dlq-topic` (must start with `reliability`),
`--redis-prefix` (must start with `edap-reliability`). The suite resets the
dedicated state before each scenario (topics recreated, Redis prefix flushed,
one aggregator process per scenario, one dedicated group per scenario) and
cleans up at the end. Do not run two copies concurrently.

The suite builds `bin/aggregator.exe` and `bin/dlq-replay.exe` by default
(`--skip-build` reuses existing binaries). Kafka admin/offset polling uses
`aiokafka` (a JVM start per Kafka CLI call is ~1 s); the raw
`kafka-consumer-groups.sh --describe` tables and `kafka-console-consumer.sh`
reads are still captured in `commands.log` at key evidence points.

### Scenario A - kill consumer mid-stream, restart, no loss / exactly-once

`reliability_raw` (3 partitions) receives 120 events with distinct
fingerprints/event_ids streamed at ~60 ms/event from a background producer
thread. When >= 15 incidents exist and the producer still has unsent events, the
test **hard-kills** the aggregator (`TerminateProcess`; no LeaveGroup, no
commit), lets the producer finish while the consumer is down, restarts the
**same group**, and waits for the backlog to drain.

Observed (run `20261219T121419Z-7a3f`):

- Kill at `produced=15/120`, `raw_end=17`, `incidents=15`; committed offsets at
  kill `5/2/8` vs end `9/9/14` (lags 4/7/6), group still `Stable` with the dead
  member. Pre-kill metrics: processed 15, incidents_produced 15, 0 retries,
  0 dead letters. Hard kill exit code 1.
- Producer finished the remaining events while the consumer was down:
  `raw_end=120`, incidents stayed at 15.
- Restart: metrics ready in 0.34 s; **first new incident after 22.13 s**. This
  is the kafka-go default 30 s consumer-group session timeout: a hard-killed
  member lingers until the coordinator evicts it, so a restarted consumer waits
  for the rebalance (the graceful path in scenario C restarts in ~0.3-0.5 s).
- Drain: 6.92 s after recovery. Final: raw `38/37/45 = 120`, committed
  `38/37/45` == end, lag 0; 120 incidents; **120 distinct incident_ids**; 120
  distinct fingerprints; **0 duplicate incident rows**; 120 processed markers
  and 120 window markers in `edap-reliability*`; DLQ 0.
- Coverage: every one of the 120 raw event_ids appears in an incident, and no
  unexpected event_id appears. Post-restart process metrics: processed 105
  (= 120 - 15 handled before the kill), incidents_produced 105, duplicate 0,
  suppressed 0, retries 0, dead_letters 0.
- 24/24 checks pass. Scenario elapsed 44.8 s.

At-least-once semantics: a kill between "incident produced" and the Redis
marker writes can redeliver the record; the deterministic `incident_id` for
`(fingerprint, window)` means any duplicate row repeats the same incident_id
(and event_id/fingerprint), which the test asserts and bounds (<= 3 extra rows).
In this run there were 0. The exactly-once boundary is the incident_id; raw
event loss is excluded by manual offset commits (`current == end`, lag 0).

### Scenario B - duplicate delivery and window suppression

Fixed `occurred_at` inside one 300 s window (`2026-01-15T10:00:01Z`, window
start `10:00:00Z`), 6 raw records interleaved:

- the **same event_id** (`...-b-dup`) delivered 3 times;
- **3 different event_ids** sharing one fingerprint (`...-b-win-fp`).

Observed: raw 6; metrics processed **2**, duplicate **2**, suppressed **2**
(outcomes total 6); incidents_produced 2; dead_letters 0; retries 0. Incidents:
2, with event_ids `{...-b-dup, ...-b-win-1}`; fingerprints `{...-b-dup-fp,
...-b-win-fp}`; the suppressed `win-2`/`win-3` never appear in an incident.
Redis: 4 processed markers (`dup`, `win-1`, `win-2`, `win-3`) and 2 window
markers, both mapped to window start unix `1768471200`. Raw records landed on
partitions 0 and 2 (3 each, partition 1 empty); committed offsets on those
partitions are `3 == 3`, lag 0. 18/18 checks pass; scenario elapsed 6.3 s.

### Scenario C - re-deliver an already processed event after restart with committed offsets

1. Produce event E on `reliability_raw`; wait for incident (1) and committed
   offsets (`current=1 == end`); stop the aggregator gracefully
   (`CTRL_BREAK_EVENT` -> Go SIGINT -> exit 0 in 0.42 s; group becomes
   `Empty`, 0 members, offsets retained).
2. While the consumer is down, re-produce the **identical bytes** (same
   event_id, fingerprint, occurred_at). Raw end becomes 2.
3. Restart the same group. It resumes from committed offsets and consumes only
   the new record: restarted-process metrics **duplicate 1, processed 0,
   suppressed 0, incidents_produced 0**; incidents stay **1** with the same
   incident_id and event_id; Redis markers stay 1 processed / 1 window;
   committed offset `2 == end`, lag 0.
4. Stop and restart again with **no new records**: after 2 s the fresh process
   metrics are all zero (duplicate 0), incidents stay 1, committed offset still
   `2 == end`, lag 0. This is direct evidence that committed offsets are
   honoured: the original and re-delivered records are not re-read.

22/22 checks pass; graceful stops 0.42 s / 0.06 s; scenario elapsed 15.3 s.

### Scenario D - poison -> dead_letter -> dlq-replay -> incident; repeated replay

Initial records:

1. **p1** (`...-d-poison-1`): valid JSON event missing `severity` (and
   fingerprint supplied) -> validation poison. Aggregator dead-letters with
   `attempts=0`, error `event missing required fields: [severity]`, payload
   preserved.
2. **p2** (`...-d-poison-2`): truncated JSON -> invalid JSON poison. Aggregator
   dead-letters with `attempts=0`, `error=decode event: ...`, original bytes kept
   under `raw_payload` (no `payload`).
3. **p3** (hand-crafted `model.DeadLetter` produced straight to
   `reliability_dlq`, `attempts=3`, error `produce incident: simulated broker
   failure`, valid `PodPending` event payload with fingerprint `...-d-fp-3`):
   simulates a retry-exhausted record so the **valid-payload** replay branch is
   exercised on real Kafka.

After the two poison raw records are processed: raw 2, DLQ 3, incidents 0,
metrics dead_letters 2 / processed 0 / incidents_produced 0, Redis markers 0.
p1/p2 envelope fields were verified (source topic/group, partition/offset,
attempts, error, payload vs raw_payload); p3 preserved attempts/error.

Dry runs (read-only, verified against raw=2 / DLQ=3 / incidents=0):

| Command | read | available | valid | repaired | synthetic | planned | produced | skipped | limit_reached |
|---|---|---|---|---|---|---|---|---|---|
| `--dry-run --limit 1` | 1 | 3 | 1 | 0 | 0 | 1 | 0 | 0 | true |
| `--dry-run --repair=false` | 3 | 3 | 1 | 0 | 0 | 1 | 0 | 2 | false |
| `--topic reliability_dlq --dry-run` (alias) | 3 | 3 | 1 | 1 | 1 | 3 | 0 | 0 | false |

Requques (each run: read 3, available 3, valid 1, repaired 1, synthetic 1,
produced 3, failed 0, skipped 0; DLQ always stays at 3):

| Replay | `occurred_at` | window(s) | metrics after | incidents after | outcome |
|---|---|---|---|---|---|
| 1 | default (replay time `2026-12-19T12:15:41.371Z`) | `2026-12-19T12:15:00Z` | processed 3, suppressed 0, dup 0, incidents_produced 3 | 3 | 3 new incidents |
| 2 | default (`...T12:15:43.680Z`, same window) | same | processed 3, **suppressed 3**, dup 0, incidents_produced 3 | 3 | all suppressed, no new incident |
| 3 | pinned `2026-01-02T00:05:01Z` | `00:05:00Z` | processed 6, suppressed 3, incidents_produced 6 | 6 | 3 new incidents in new window |
| 4 | pinned `2026-01-02T00:05:01Z` | same | processed 6, **suppressed 6**, incidents_produced 6 | 6 | all suppressed |
| 5 | pinned `2026-01-02T00:10:01Z` | `00:10:00Z` | processed 9, suppressed 6, incidents_produced 9 | 9 | 3 new incidents in next window |

Final: raw **17** (2 poison + 5 replays x 3), DLQ **3** (unchanged), incidents
**9** = 3 fingerprints x 3 windows, processed outcomes **9**, suppressed **6**,
duplicate 0, dead_letters 2, retries 0, Redis processed markers **15** (9
processed + 6 suppressed), window markers **9**, committed == end/lag 0 (all
three raw partitions). Every incident event_id is a new `replay-<uuid>`; none
reuses p1/p2/p3 ids. Per-incident checks verify:

- **p1** (all 3 windows): severity repaired to `warning`, type/fingerprint
  preserved, `_replay.original_event_id == p1`, `repairs: ["severity"]`,
  `original_payload` is the original (no severity) and `original_payload.event_id
  == p1`, source group/topic, `dlq_topic`, `dlq_partition`/`dlq_offset` equal
  the actual DLQ Kafka coordinates, `source_offset` equals the envelope's raw
  offset, attempts 0, error names severity.
- **p2** (all 3 windows): type `Replay`, severity `warning`, source
  `dlq-replay`, fingerprint `dlq-replay-63f5637379a47c9c` = derived sha256 of
  the truncated bytes, `_replay.original_raw` equals the truncated JSON, no
  `original_payload`, attempts 0, DLQ offset/source offset match.
- **p3** (all 3 windows): type `PodPending`, severity/fingerprint preserved,
  `_replay.original_event_id == p3`, attempts 3, error preserved, source_offset
  5, payload `recovered_from=retry-exhausted`, no repairs, DLQ Kafka offset
  matches.
- Pinned-window events carry the pinned `occurred_at` exactly; window mapping is
  3 fingerprints x {replay-time window, pinned window 1, pinned window 2}.

**Repeated replay behaviour (by design):** every replay gets a new `event_id`
and a new `occurred_at`, so idempotency markers never suppress it; the
fingerprint is preserved (or derived stably for synthetic events), so a repeated
replay **inside the same window is suppressed** and **a replay into a new
window emits a new incident**. With the default replay-time `occurred_at`, this
means repeated replays are safe within the current 300 s window and one new
incident per fingerprint appears after the window rolls over (up to 300 s
later). To keep the evidence deterministic the test pins `occurred_at` to two
fixed windows for replays 3-5 instead of waiting for the wall clock; the
aggregator logic is identical. Replays 1-2 use the default replay time and were
aligned to a window boundary so both share one window.

258/258 checks pass; scenario elapsed 22.2 s.

### Executor / action duplicate idempotency

Not duplicated here: action ingestion duplicate idempotency, approval state
machine and audit are already covered in `docs/executor.md`
("Idempotency and duplicate delivery", `action_id` primary key + Postgres
tests). The replay tool in this change is for the aggregator's `raw_events`
dead-letter path; replaying action DLQ records would need the action contract
and is out of scope.

## Final live-state isolation (run `20261219T121419Z-7a3f`)

Before and after the suite (identical):

- live `aggregator` group: `Stable`, 1 member; `raw_events` committed == end:
  `0: 9376/9376`, `1: 10589/10589`, `2: 9345/9345`, lag 0 on all partitions;
- live topic end offsets: `raw_events {0:9376, 1:10589, 2:9345}`, `incidents
  {0:936, 1:916, 2:1051}`, `dead_letter {0:1}` (external platform drill),
  `actions {0:4, 1:7, 2:8}`;
- Redis: `DBSIZE 52802`, `edap:*` keys `27838` both sides; no suite markers
  (`rel-<run-id>-`, replay-related keys) under live `edap:*`;
- live additions during the run: raw 0, dead_letter 0, actions 0.

Cleanup verification: leftover topics `[]`, leftover groups `[]`, leftover
Redis keys under `edap-reliability*` `[]`, metrics port `:9122` free. No
`aggregator.exe` / `dlq-replay.exe` processes remain (checked with
`Get-Process`). Kafka consumer group delete succeeded for
`reliability-agg-kill`, `-dup`, `-replay`, `-dlq`; dedicated topics deleted.

## Cleanup and reproducibility

- Default: the suite deletes its dedicated topics and consumer groups, flushes
  `edap-reliability*`, stops every aggregator it started, and verifies all of
  the above. `--no-cleanup` leaves state for inspection (cleanup checks then
  report skipped).
- The replay CLI never commits or deletes DLQ records. Repeated `--requeue`
  runs replay the same backlog; window suppression is the safety net inside a
  window, and a new window intentionally yields new incidents.
- To reproduce: start the Compose stack (Kafka `:29092`, Redis `:6380`), then run
  `powershell -NoProfile -ExecutionPolicy Bypass -File scripts\reliability\run.ps1`
  (~105 s). The run id/dir is printed and copied to
  `logs/reliability/summary-latest.json`. Exit code is non-zero if any check
  fails.
- Manual cleanup if a run is interrupted: delete topics `reliability_raw`,
  `reliability_incidents`, `reliability_dlq`; delete groups
  `reliability-agg-kill`, `-dup`, `-replay`, `-dlq`; flush
  `edap-reliability*`; stop any `bin/aggregator.exe` started by the suite.

## Limitations and notes

- **At-least-once, not exactly-once.** The aggregator commits offsets only after
  handling; a crash between producing an incident and writing the Redis
  idempotency/window markers can produce a duplicate incident with the same
  deterministic `incident_id`. Scenario A asserts this invariant and observed 0
  duplicates; downstream consumers should upsert/dedupe on `incident_id`.
- **Hard-kill recovery is slow by design of the client.** kafka-go's default
  consumer-group session timeout is 30 s; Scenario A measured 22.1 s from
  restart to the first new incident (30.1 s after the kill). Graceful shutdown
  (`CTRL_BREAK_EVENT`/SIGINT) leaves the group cleanly and restarts in
  ~0.3-0.5 s (Scenario C). The aggregator does not expose a session-timeout env
  in this repo (out of scope to change `cmd/aggregator`).
- **Counters reset on restart.** Prometheus counters are per process. Scenario
  A scrapes before the kill (15 processed) and after restart (105 processed)
  and uses Redis markers + incident rows + committed offsets for full account.
- **Repair is intentionally lossy.** Repaired/synthetic events are normalized to
  the `model.Event` contract: unknown extra fields are dropped, schema version
  is forced to `1.0`, and defaults are applied; original bytes are preserved
  under `_replay.original_payload` / `_replay.original_raw`. Use
  `--dry-run` (default) first and `--repair=false` to skip unreplayable records.
- **`--occurred-at` is an operator override.** It is not validated against the
  wall clock (past/future allowed) and is what makes repeated-replay evidence
  deterministic. A pinned timestamp in an already-marked window is suppressed;
  a new window creates a new incident.
- **DLQ snapshot, not tailing.** The tool reads `[first offset, high watermark)`
  per partition as of start. Records appended while it runs are not replayed
  (rerun to pick them up). DLQ record order is partition order; the two poison
  records may appear in either order and the suite identifies them by content.
- **Live environment is shared.** Other agents/kind/k6/platform drills can add
  live records or change global `edap:*` Redis counts during a run. Isolation
  checks therefore assert suite-owned facts (dedicated topics/groups/prefix,
  no suite markers in live records/keys, non-decreasing live offsets, healthy
  live group) and record background drift rather than requiring global equality.
  See "Background drift" above. The suite itself never writes live topics,
  joins the live group, or writes outside `edap-reliability*`.
- **Windows-focused harness.** `CTRL_BREAK_EVENT` (mapped to Go SIGINT) is used
  for graceful shutdown; on Linux the suite falls back to SIGTERM. The
  PowerShell wrapper targets Windows PowerShell 5.1 (the `pwsh` 7 binary is not
  installed here).
- **Ports.** Metrics `:9121` is occupied by redis-exporter here and `:9102` by
  the live aggregator; the suite uses `:9122` (configurable).
- **Not exercised:** live `dead_letter` replay to live `raw_events` (only the
  dedicated DLQ was replayed); executor/action DLQ replay; multi-replica
  aggregator failover; long-running DLQ tailing; replay of DLQ records larger
  than the 10 MiB reader ceiling; `--occurred-at` time-zone forms other than
  RFC3339 (`Z`/offset) — the CLI rejects unparseable values.

## Follow-ups

1. Wire `edap_aggregator_*` counters into an alert/panel for dead-letter rate
   and replay operator actions (the suite's replay summary is JSON, easy to
   ship to a log/metric).
2. Optional: expose a consumer-group session timeout / rebalance setting on the
   aggregator (the 22 s hard-kill recovery is the main availability gap found
   by Scenario A).
3. Optional: add an executor-specific replay path for `actions` DLQ records
   (needs the action contract, not the raw-event repair policy).
4. Optional: run the suite on Linux CI against an ephemeral Kafka/Redis
   (the current evidence is against the local Compose stack on Windows).
