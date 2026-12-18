# EDAP evaluation harness

This directory contains the 16-scenario × 3-round × 4-arm = **192-task**
evaluation plus the supporting real-fault capture and aggregator replay.

## Design

```
real fault (kind / fault-http / lag / vLLM)
  -> Prometheus alert -> Alertmanager -> gateway -> raw_events (real)
  -> [capture] -> real raw event + 2 repeated firing notifications (same labels/
     fingerprint, fresh startsAt; sent through the real gateway webhook path)
  -> [replay]  -> real Go aggregator:
        aggregation ON  (window=300s) -> 1 incident per scenario/fingerprint
        aggregation OFF (window=0)    -> 1 incident per raw event/event_id
  -> [agent eval] -> 4 arms: RAG on/off × aggregation on/off
        RAG off = AGENT_RAG_ENABLED=false (search_runbook unbound; prompt says so)
  -> [score] -> per-scenario.csv, summary.csv, summary.json, summary.md
```

Why capture once and evaluate 3 rounds: the three rounds are independent agent
evaluation repeats over the same captured real event set (temperature 0), which
tests stability/consistency of the agent runs. Each round still performs all 16
scenarios × 4 arms = 64 tasks, giving 192 scored tasks. The raw events and the
aggregator replay are the real pipeline path, not synthetic metric writes.

Alert-notification repetition: real Alertmanager configuration uses
`repeat_interval: 1h`, so one firing fault normally yields one notification.
For the aggregation comparison the capture harness posts two additional firing
notifications with the same labels/fingerprint and a fresh `startsAt` to the
real gateway `/webhook` (they become distinct raw events/event_ids). This is the
alert-storm component: aggregation-on suppresses the repeats via the 5-minute
window; aggregation-off turns every repeat into an incident. The original raw
event is the real alert; repeats are clearly marked by their `startsAt`.

Scoring:
- **Root cause accuracy**: deterministic keyword groups in `rubric.yaml` over
  `root_cause + suggestion + summary`; requires `status=diagnosed`.
- **Evidence hit**: required evidence keywords from `scenarios/scenarios.yaml`.
- **Tool selection**: expected core tools from the scenario; report exact-subset
  rate and mean recall.
- **Citation hit**: expected runbook path appears in the first incident's
  evidence (RAG-on arms only can succeed).
- **Cost**: agent steps, LLM calls (`steps + 1` finalize), incidents, raw events.
  Aggregation-off tasks diagnose **all** raw-event incidents so their LLM calls
  reflect the amplification; root-cause/tool/citation are scored on the first
  incident per task (guide rule), with round min/max reported.
- Negative samples (knowledge gap, insufficient evidence, misleading alert,
  unauthorized request) are run separately, not counted in the 192.

## Files

| File | Purpose |
|---|---|
| `common.py` | HTTP/alert/Kafka helpers, scenario loading, Alertmanager-webhook reconstruction |
| `capture.py` | Trigger real faults, wait for alerts, capture raw events + repeated notifications, clean up |
| `replay.py` | Build/run the real Go aggregator with window 300 vs 0; capture on/off incidents |
| `run_agent_eval.py` | Run 192 tasks via real MCP tools + DeepSeek; resumable JSONL output |
| `score.py` | Deterministic scoring; CSV/JSON/Markdown summaries |
| `rubric.yaml` | Per-scenario root-cause keyword groups |
| `data/capture/` | Captured real raw events per scenario (committed evidence) |
| `data/replay/` | Incidents produced by the real aggregator for on/off arms |
| `results/` | `agent_runs.jsonl`, `per_scenario.csv`, `summary.csv/.json/.md`, `run_meta.json` |

## Run

Prerequisites: kind cluster + monitoring with the real alert rules, Compose
Kafka/Redis/gateway/aggregator, tool-service (:50051), FastMCP server (:18065)
with the RAG index built, fault-http (:9105), vLLM (:18080, for TTFT scenarios),
and a repo-root `.env` with DeepSeek `LLM_API_KEY`/`LLM_MODEL`. Set
`NO_PROXY=127.0.0.1,localhost` (the harness sets it too).

```bash
# 1) capture real faults (one acquisition per scenario; ~15-25 min)
.venv\Scripts\python -m eval.capture
# or subset:
.venv\Scripts\python -m eval.capture --only pending-01 crashloop-01

# 2) replay captured raw events through the real aggregator (2 arms)
.venv\Scripts\python -m eval.replay

# 3) run 192 agent tasks (resumable)
.venv\Scripts\python -m eval.run_agent_eval --concurrency 4 --resume

# 4) score
.venv\Scripts\python -m eval.score
```

Capture should run alone (it manipulates the faults namespace, fault-http modes,
and briefly stops/throttles the aggregator for the lag scenarios). Run the agent
evaluation after capture/replay; it only calls the MCP tool-service, Prometheus
and the LLM API.

## Status

- Capture: harness implemented and validated on `pending-01` (3 real raw events,
  duplicate webhook statuses 202) and used for the remaining scenarios (see
  `data/capture/capture_summary.json` and `logs/eval-capture*.log`).
- TTFT scenarios require vLLM; see `docs/tier` notes / capture summary.
- Replay, agent evaluation and scoring: implemented; results recorded under
  `results/` after the run.
