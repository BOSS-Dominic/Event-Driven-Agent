# EDAP evaluation summary

Tasks: **168** (16 scenarios × 3 rounds × 4 arms) — model/agent runs recorded in `agent_runs.jsonl`; scoring uses the first incident per task.

| Arm | Tasks | Root-cause acc. | Round range | Tool exact | Mean tool recall | Evidence all | Citation hit | Avg steps | LLM calls (total) | Avg LLM/task | Incidents | Raw events |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| agg_off_rag_off | 42 | 92.9% | 92.9%–92.9% | 0.0% | 55.0% | 76.2% | 0.0% | 4.76 | 728 | 17.33 | 126 | 126 |
| agg_off_rag_on | 42 | 95.2% | 92.9%–100.0% | 73.8% | 91.7% | 95.2% | 100.0% | 5.00 | 748 | 17.81 | 126 | 126 |
| agg_on_rag_off | 42 | 83.3% | 71.4%–92.9% | 0.0% | 58.5% | 71.4% | 0.0% | 4.86 | 246 | 5.86 | 42 | 126 |
| agg_on_rag_on | 42 | 95.2% | 92.9%–100.0% | 71.4% | 90.5% | 92.9% | 97.6% | 4.98 | 251 | 5.98 | 42 | 126 |

## Method notes

- Raw events were captured from real fault runs (one acquisition per scenario; each real alert notification plus two additional firing notifications with the same labels/fingerprint and fresh startsAt through the real Alertmanager-webhook path).
- Replay through the real Go aggregator: `AGGREGATION_WINDOW=300` (on) produces one incident per scenario; `AGGREGATION_WINDOW=0` (off) produces one incident per raw event.
- RAG on/off is `AGENT_RAG_ENABLED=true/false`; aggregation off tasks diagnose all raw-event incidents, so their LLM-call total is the honest alert-storm cost; root-cause/tool/citation metrics are scored on the first incident per task.
- Root-cause accuracy uses the deterministic keyword rubric in `eval/rubric.yaml`; it is not an LLM judge. Negative samples are outside the 192 tasks.
- Model and prompt version are in `run_meta.json`.
