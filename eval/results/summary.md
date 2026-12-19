# EDAP evaluation summary

Tasks: **192** (16 scenarios × 3 rounds × 4 arms) — model/agent runs recorded in `agent_runs.jsonl`; scoring uses the first incident per task.

| Arm | Tasks | Root-cause acc. | Round range | Tool exact | Mean tool recall | Evidence all | Citation hit | Avg steps | LLM calls (total) | Avg LLM/task | Incidents | Raw events |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| agg_off_rag_off | 48 | 95.8% | 87.5%–100.0% | 0.0% | 51.2% | 75.0% | 0.0% | 5.02 | 868 | 18.08 | 144 | 144 |
| agg_off_rag_on | 48 | 100.0% | 100.0%–100.0% | 81.2% | 94.3% | 100.0% | 100.0% | 5.35 | 908 | 18.92 | 144 | 144 |
| agg_on_rag_off | 48 | 97.9% | 93.8%–100.0% | 0.0% | 55.4% | 81.2% | 0.0% | 5.21 | 298 | 6.21 | 48 | 144 |
| agg_on_rag_on | 48 | 100.0% | 100.0%–100.0% | 81.2% | 94.3% | 100.0% | 100.0% | 5.35 | 305 | 6.35 | 48 | 144 |

## Method notes

- **Live per-scenario**: each real fault stayed active while its 12 tasks (4 arms × 3 rounds) diagnosed it, so Kubernetes/Prometheus evidence existed during every diagnosis. Source: `eval/live_eval.py`.
- Per scenario: the real alert + two repeated firing notifications through the real gateway (same labels/fingerprint, fresh startsAt) = 3 raw events; replayed immediately through the real Go aggregator.
- Aggregation ON (`AGGREGATION_WINDOW=300`) → 1 incident per scenario; OFF (`AGGREGATION_WINDOW=0`) → 1 incident per raw event. RAG on/off is `AGENT_RAG_ENABLED=true/false`.
- Aggregation-off tasks diagnose all 3 raw-event incidents; LLM calls are summed over them (honest alert-storm cost); root-cause/tool/citation metrics are scored on the first incident per task, with 3-round min/max shown.
- Root-cause accuracy uses the deterministic keyword-group rubric in `eval/rubric.yaml`; it is not an LLM judge. Negative samples are outside the 192 tasks.
- Model `deepseek-chat`, temperature 0, prompt `2026-12-19.1`; a first-pass 180-task run (prompt `2026-12-18.4`, before the runbook/prompt fixes) is archived under `eval/results/e1/` for comparison.
