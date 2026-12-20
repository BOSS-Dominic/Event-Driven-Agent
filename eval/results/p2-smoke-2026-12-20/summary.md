# Prompt 2026-12-19.2 live smoke — 16 scenarios × 1 round × RAG-on/agg-on

Generated 2026-12-20T09:47:18.931606Z; design: live per-scenario (fault active during diagnosis), raw events replayed through the real aggregator, one task per scenario. This is a **prompt-change smoke check**, not a replacement for the 192-task E2 evaluation (which used prompt `2026-12-19.1`).

- scenarios ok: 16/16
- tasks: 16  |  root-cause accuracy: 1.0  |  evidence-all: 1.0  |  citation hit: 1.0
- tool-exact: 0.75  |  mean tool recall: 0.9271  |  avg LLM calls/task: 6.62  |  avg steps: 5.62

| Scenario | Status | Root cause | Citation | Tool exact | Mean tool recall | LLM calls | Elapsed s |
|---|---|---|---|---|---:|---:|---:|
| pending-01 | diagnosed | yes | yes | yes | 1.0 | 7 | 11.53 |
| pending-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 8.61 |
| crashloop-01 | diagnosed | yes | yes | no | 0.75 | 6 | 10.67 |
| crashloop-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 9.2 |
| oom-01 | diagnosed | yes | yes | no | 0.75 | 6 | 11.45 |
| oom-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 11.2 |
| imagepull-01 | diagnosed | yes | yes | no | 0.6667 | 6 | 9.05 |
| imagepull-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 11.16 |
| pvc-01 | diagnosed | yes | yes | yes | 1.0 | 6 | 8.05 |
| pvc-02 | diagnosed | yes | yes | yes | 1.0 | 5 | 8.61 |
| lag-01 | diagnosed | yes | yes | yes | 1.0 | 7 | 10.16 |
| lag-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 9.53 |
| ttft-01 | diagnosed | yes | yes | yes | 1.0 | 7 | 11.19 |
| ttft-02 | diagnosed | yes | yes | yes | 1.0 | 7 | 10.05 |
| http5xx-01 | diagnosed | yes | yes | yes | 1.0 | 7 | 12.55 |
| http5xx-02 | diagnosed | yes | yes | no | 0.6667 | 7 | 13.14 |

Caveats: one round per scenario (no stability/repeat measurement); RAG-on/aggregation-on only; temperature 0; deterministic keyword rubric; prompt smoke uses the same real runbooks and live cluster; see `docs/eval-results-p2.md`.
