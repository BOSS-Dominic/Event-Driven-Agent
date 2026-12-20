# Prompt `2026-12-19.2` live smoke — 16 scenarios × 1 round × RAG-on/agg-on

Status: **complete, 2026-12-20 09:47–10:12 UTC** — 16/16 scenarios diagnosed,
**100% root-cause accuracy**, 100% evidence-complete, 100% citation hit, 0 errors.
This is a **prompt-change smoke check**, not a replacement for the 192-task E2
evaluation (which used prompt `2026-12-19.1` and remains archived unchanged).

## Why this exists

The 192-task E2 evaluation was produced with prompt `2026-12-19.1`. Prompt
`2026-12-19.2` added structured remediation fields (`operation`/`namespace`/
`deployment`/`params`), similar-case memory injection, correlated-incident
guidance and the `validate_runbook_citations` tool. The output shape therefore
changed after E2, and no E2 number was measured on `.2`. This smoke re-checks
the current prompt on the same 16 real fault scenarios with one task each
(RAG-on, aggregation-on), using the same live design and deterministic rubric.

## Method

- Script: `eval/p2_smoke.py` (`python -m eval.p2_smoke`); 16 scenarios,
  **1 round**, **RAG-on + aggregation-on** only, temperature 0, model
  `deepseek-chat`.
- For each scenario, sequentially: reset faults → align to a 5-minute window →
  trigger the real fault → wait for the real Prometheus/Alertmanager alert →
  capture the real raw event + 2 repeated notifications through the real
  gateway → replay through the real aggregator (window 300 → 1 incident) →
  diagnose with the real agent/tools while the fault is still active → clean up.
- MCP is auth-on (`MCP_AUTH_TOKEN`); the agent used the live tool-service,
  Prometheus, kind and runbook RAG (291-chunk live index at run time).
- Raw events / replayed incidents are stored under `eval/data/p2/`; per-task
  records and scores under `eval/results/p2-smoke-2026-12-20/`. **No E2 files
  (`eval/results/agent_runs.jsonl`, `eval/data/live/`, etc.) were modified.**

Reproduce:

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
.\.venv\Scripts\python.exe -m eval.p2_smoke
# subset: .\.venv\Scripts\python.exe -m eval.p2_smoke --only pending-01 crashloop-01
```

## Results

| Metric | P2 smoke (n=16) | E2 agg-on/RAG-on (n=48, prompt 19.1) |
|---|---:|---:|
| Root-cause accuracy | **100%** (16/16) | 100% (48/48) |
| Evidence complete | **100%** | 100% |
| Citation hit | **100%** | 100% |
| Tool-set exact | 75.0% (12/16) | 81.2% (39/48) |
| Mean tool recall | 92.71% | 94.3% |
| Avg steps | 5.62 | ~5.0 |
| Avg LLM calls/task | 6.62 | 6.35 |
| Errors / insufficient evidence | 0 / 0 | 0 / 0 |

Per-scenario:

| Scenario | Root cause | Evidence | Citation | Tool exact | Tool recall | LLM calls | Elapsed s |
|---|---|---|---|---|---:|---:|---:|
| pending-01 | yes | yes | yes | yes | 1.000 | 7 | 11.53 |
| pending-02 | yes | yes | yes | yes | 1.000 | 7 | 8.61 |
| crashloop-01 | yes | yes | yes | no | 0.750 | 6 | 10.67 |
| crashloop-02 | yes | yes | yes | yes | 1.000 | 7 | 9.20 |
| oom-01 | yes | yes | yes | no | 0.750 | 6 | 11.45 |
| oom-02 | yes | yes | yes | yes | 1.000 | 7 | 11.20 |
| imagepull-01 | yes | yes | yes | no | 0.667 | 6 | 9.05 |
| imagepull-02 | yes | yes | yes | yes | 1.000 | 7 | 11.16 |
| pvc-01 | yes | yes | yes | yes | 1.000 | 6 | 8.05 |
| pvc-02 | yes | yes | yes | yes | 1.000 | 5 | 8.61 |
| lag-01 | yes | yes | yes | yes | 1.000 | 7 | 10.16 |
| lag-02 | yes | yes | yes | yes | 1.000 | 7 | 9.53 |
| ttft-01 | yes | yes | yes | yes | 1.000 | 7 | 11.19 |
| ttft-02 | yes | yes | yes | yes | 1.000 | 7 | 10.05 |
| http5xx-01 | yes | yes | yes | yes | 1.000 | 7 | 12.55 |
| http5xx-02 | yes | yes | yes | no | 0.667 | 7 | 13.14 |

Tool-set exact misses: `crashloop-01` (0.75), `oom-01` (0.75), `imagepull-01`
(0.667), `http5xx-02` (0.667). All four still rooted the cause correctly with
evidence and a citation; this is the same kind of “did not call every expected
core tool” gap seen in E2 (`tool_exact` 81.2% RAG-on), not a diagnosis failure.

## Structured remediation coverage

The `.2` contract was exercised: **4/16 tasks emitted a structured primary
action** — `patch_resources` for `pending-01`, `oom-01`, `oom-02`, and
`rollback_deployment` for `crashloop-01`. The other scenarios proposed
text-only suggestions (e.g. add capacity, fix manifest/StorageClass), which the
real backend would refuse/skip; that is expected because the supported backend
operations are deliberately only `patch_resources` / `scale_deployment` /
`rollback_deployment`.

## Read this honestly

- **One round only**: no stability/variance measurement. E2’s 3 rounds were
  temperature-0 repeats of the same incidents; this smoke has 1 round/scenario.
- **Only RAG-on/aggregation-on**: no RAG-off or aggregation-off arm, so it
  cannot re-estimate the RAG/aggregation ablations. Those remain E2 (`19.1`).
- **Small n**: 16 vs 48 tasks in the E2 arm; the 75% vs 81.2% tool-exact and
  6.62 vs 6.35 LLM-call differences are within small-sample noise and are
  reported as observed, not as a regression or improvement claim.
- **Deterministic rubric** (keyword/group matching), same as E2; no human judge.
- **Same synthetic element as E2**: 2 repeated notifications per scenario are
  injected through the real gateway (Alertmanager repeat interval is 1 h); the
  real alert + fault are real. Aggregation-on collapses them to 1 incident.
- **Not a new generalization study**: it is the same 16 scenario definitions and
  a re-triggered live run on 2026-12-20; prompt `2026-12-19.2` is the only
  material change (plus live RAG index/tool changes).
- **E2 remains the official 192-task result** (RAG-on 100%, RAG-off 95.8%/97.9%,
  aggregation −66% LLM calls). This smoke only answers “does `.2` still diagnose
  the 16 scenarios correctly?” — yes, 16/16.

## Evidence

- `eval/results/p2-smoke-2026-12-20/summary.md` / `summary.json` (scores, per-scenario rows, errors=[])
- `eval/results/p2-smoke-2026-12-20/agent_runs.jsonl` (16 raw task records with tool logs/diagnoses)
- `eval/results/p2-smoke-2026-12-20/task_scores.jsonl` / `run-<scenario>.json`
- `eval/data/p2/capture/<scenario>/raw_events.json` and `eval/data/p2/live/<scenario>/incidents_on.json`
- `logs/p2-smoke-full.log` (gitignored; full run output)
- Run metadata: prompt `2026-12-19.2`, model `deepseek-chat`, 16 scenarios,
  48 raw events, 16 tasks, 106 LLM calls, 0 errors; completed 2026-12-20T10:12Z.
