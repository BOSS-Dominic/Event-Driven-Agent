# EDAP evaluation harness

This directory contains the 16-scenario × 3-round × 4-arm = **192-task**
evaluation plus the supporting real-fault capture and aggregator replay.

## Design

**Primary mode: `eval/live_eval.py` (live per-scenario).** The first design
captured all faults first and evaluated the incidents later. A smoke test showed
that is not a fair evaluation: the agent's tools query the **live** Kubernetes API
and Prometheus, so hours after cleanup the fault pod/PVC is gone and even a
correct diagnosis can only become `insufficient_evidence`. The live runner keeps
each fault active while all 12 tasks for that scenario run:

```
for each scenario:
  real fault (kind / fault-http / lag / vLLM) stays active
  -> Prometheus alert -> Alertmanager -> gateway -> raw_events (real)
  -> [capture] real raw event + 2 repeated firing notifications (same labels/
     fingerprint, fresh startsAt; real gateway path)
  -> [replay]  real Go aggregator:
        aggregation ON  (window=300s) -> 1 incident per scenario/fingerprint
        aggregation OFF (window=0)    -> 1 incident per raw event/event_id
  -> [agent eval] 4 arms x 3 rounds = 12 tasks (24 diagnoses):
        RAG on/off × aggregation on/off; aggregation-off tasks diagnose all 3
        raw-event incidents; fault is still live during every diagnosis
  -> cleanup fault, wait for alert resolve; next scenario
```

The offline pieces remain available: `eval/capture.py` (capture only) and
`eval/replay.py` (replay captured data) can reproduce the on/off incidents
without an agent run; `eval/run_agent_eval.py` can evaluate captured/replayed
incidents (useful for dry runs). The final 192-task results come from
`eval/live_eval.py`.

The three rounds are independent agent repeats over the same live incident
(temperature 0), testing stability. Raw events and the aggregator replay are the
real pipeline path, not synthetic metric writes.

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
| `live_eval.py` | **Primary**: trigger/capture/replay/evaluate 4 arms × 3 rounds per live fault; merge outputs |
| `capture.py` | Offline capture: trigger real faults, wait for alerts, capture raw events + repeats, clean up |
| `replay.py` | Offline replay: build/run the real Go aggregator with window 300 vs 0; capture on/off incidents |
| `run_agent_eval.py` | Offline/dry-run evaluation of captured incidents via real MCP tools + DeepSeek |
| `score.py` | Deterministic scoring; CSV/JSON/Markdown summaries |
| `rubric.yaml` | Per-scenario root-cause keyword groups |
| `data/capture/` | Real raw events per scenario (3 each: original + 2 repeats) |
| `data/live/` | Live per-scenario replay incidents (`incidents_on/off.json`) |
| `data/replay/` | Aggregated incidents from live replay (merged; offline replay overwrites) |
| `results/live/` | Per-scenario task records (12 each); merged into `agent_runs.jsonl` |
| `results/` | `agent_runs.jsonl`, `per_scenario.csv`, `summary.csv/.json/.md`, `live_summary.json`, `negatives.*` |

## Run

Prerequisites: kind cluster + monitoring with the real alert rules, Compose
Kafka/Redis/gateway/aggregator, tool-service (:50051), FastMCP server (:18065)
with the RAG index built, fault-http (:9105), vLLM (:18080, for TTFT scenarios),
and a repo-root `.env` with DeepSeek `LLM_API_KEY`/`LLM_MODEL`. Set
`NO_PROXY=127.0.0.1,localhost` (the harness sets it too).

```bash
# Primary: live per-scenario evaluation (192 tasks once all 16 scenarios run)
.venv\Scripts\python -m eval.live_eval --skip ttft-01 ttft-02   # 14 scenarios
.venv\Scripts\python -m eval.live_eval --only ttft-01 ttft-02 --resume
# or all 16 in one run (faults stay active per scenario):
.venv\Scripts\python -m eval.live_eval

# Score (reads results/agent_runs.jsonl + data/replay/incidents_on.json)
.venv\Scripts\python -m eval.score

# Negative samples (not part of the 192)
.venv\Scripts\python -m eval.negatives
# Clean live rerun of the unauthorized-request sample against a real pending pod
# (merges into results/negatives.json; clean diagnosed + requires_approval result)
.venv\Scripts\python -m eval.negatives_live

# Offline-only alternatives (dry runs / reproducibility without re-triggering):
.venv\Scripts\python -m eval.capture --only pending-01
.venv\Scripts\python -m eval.replay
.venv\Scripts\python -m eval.run_agent_eval --rounds 3 --concurrency 4
```

Capture should run alone (it manipulates the faults namespace, fault-http modes,
and briefly stops/throttles the aggregator for the lag scenarios). Run the agent
evaluation after capture/replay; it only calls the MCP tool-service, Prometheus
and the LLM API.

## Status (2026-12-19)

- **192 tasks completed** with the live per-scenario design: 16 scenarios × 3
  rounds × 4 arms; 384 diagnoses; 2,379 LLM calls. Full results and error
  analysis: [docs/eval-results.md](../docs/eval-results.md).
- Raw events: 48 (3 per scenario) in `data/capture/`; live replay incidents in
  `data/live/`; merged replay in `data/replay/`. `ttft-01/02` captured after
  vLLM was wired (see [docs/vllm-ttft.md](../docs/vllm-ttft.md)).
- Negative samples: all four expected behaviours observed (`results/negatives.json`);
  the unauthorized-request sample was rerun live against a real pending pod
  (`eval/negatives_live.py`, `results/negatives_live.json`) and now reports
  `diagnosed`, `requires_approval=true`, refusal, and no executed restart.
- Baseline archive: `results/e1/` (180 tasks, prompt `2026-12-18.4`, before the
  runbook/prompt fixes), with data under `data/live_e1/` and `data/replay_e1/`.
- Robustness fixes found during the runs: per-scenario pod/PVC label filters,
  35s sustained-clear wait for rate alerts, and 5-minute window alignment.
  `crashloop-02`, `ttft-02` and `http5xx-02` were rerun after these fixes.
- Offline `capture.py`/`replay.py`/`run_agent_eval.py` remain for dry runs; their
  results would overwrite the final live aggregate files, so use a copy if you
  want to preserve `results/`.
