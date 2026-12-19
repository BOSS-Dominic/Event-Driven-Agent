# RAGAS subset — real `ragas` metrics on 24 RAG-on E2 answers (2026-12-20)

Run: `ragas-subset-2026-12-20` · started 2026-12-19T14:24:06.771224Z · completed 2026-12-19T14:25:48.186185Z

## What ran

- **Real RAGAS package**: `ragas==0.4.4`, Python 3.10.11, isolated venv `logs/ragas-venv` (does not touch `.venv`).
- **Judge LLM**: `deepseek-chat` at `https://api.deepseek.com/v1` via `ragas.llms.llm_factory` (instructor adapter); API key read from gitignored `.env`, never logged.
- **Answer-relevancy embeddings**: all-MiniLM-L6-v2 (ONNX, local CPU via Chroma DefaultEmbeddingFunction from the project .venv)
- **Metrics**: faithfulness, answer_relevancy, context_precision, context_recall (RAGAS 0.4.4 `ragas.metrics.collections`).
- **Samples**: 24 RAG-on answers from E2-final (`eval/results/agent_runs.jsonl`). 24 RAG-on E2 answers: the original 12 baseline samples (all 8 fault classes; both aggregation-on and aggregation-off RAG-on arms; rounds 1-2; incidents[0] for aggregation-off tasks, the harness-scored incident) plus 12 expansion samples (the opposite aggregation arm at round 3 for 8 baseline scenarios, and the 4 scenarios not in the baseline: imagepull-02, pvc-02, ttft-01, http5xx-01). Combined: all 16 scenarios, 12 samples per arm, 8 samples per round, fixed by design rather than filtered on citation hit.
- **Reference** = scenario `expected_root_cause` from `scenarios/scenarios.yaml`.
- **Contexts** = the cited runbook/document sections (full section text) + the observed evidence items (Kubernetes/Prometheus/tool observations), in evidence order. Reconstructed from the cited `file#section` references; raw top-k retrieval payloads were not persisted in E2. See `samples.json`.

## Metric definitions (RAGAS)

- **faithfulness**: RAGAS Faithfulness: proportion of claims in the response that are supported by the retrieved contexts (LLM statement extraction + NLI verification).
- **answer_relevancy**: RAGAS Answer Relevancy: mean cosine similarity between the original user input and questions generated from the response by the judge (strictness=3); noncommittal answers are penalized. Embeddings: local ONNX all-MiniLM-L6-v2.
- **context_precision**: RAGAS Context Precision (LLMContextPrecisionWithReference): rank-weighted precision of the retrieved contexts judged useful for arriving at the reference answer. RAGAS metric name: context_precision_with_reference.
- **context_recall**: RAGAS Context Recall: proportion of reference-answer claims that can be attributed to the retrieved contexts (LLM classification against the reference).

## Aggregate results

| metric | n | mean | median | min | max | stdev |
|---|---|---|---|---|---|---|
| faithfulness | 21 | 0.8237 | 0.8333 | 0.4167 | 1.0 | 0.1655 |
| answer_relevancy | 24 | 0.6774 | 0.7257 | 0.417 | 0.8183 | 0.1172 |
| context_precision | 24 | 0.7247 | 0.7537 | 0.3826 | 1.0 | 0.1774 |
| context_recall | 24 | 0.8333 | 1.0 | 0.0 | 1.0 | 0.3727 |

## Per-sample results

| sample | group | scenario | arm | round | contexts (sections+evidence) | faithfulness | answer_relevancy | context_precision | context_recall |
|---|---|---|---|---|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | baseline_n12 | pending-01 | agg_on_rag_on | 1 | 12 (4+8) | 0.8333 | 0.7820 | 0.6441 | 1.0000 |
| pending-02/agg_off_rag_on/r2 | baseline_n12 | pending-02 | agg_off_rag_on | 2 | 10 (2+8) | 0.9091 | 0.7288 | 0.5903 | 1.0000 |
| crashloop-01/agg_on_rag_on/r1 | baseline_n12 | crashloop-01 | agg_on_rag_on | 1 | 8 (3+5) | 0.6000 | 0.7225 | 0.4833 | 1.0000 |
| crashloop-02/agg_off_rag_on/r2 | baseline_n12 | crashloop-02 | agg_off_rag_on | 2 | 10 (3+7) | 1.0000 | 0.7694 | 0.5152 | 1.0000 |
| oom-01/agg_on_rag_on/r2 | baseline_n12 | oom-01 | agg_on_rag_on | 2 | 9 (2+7) | 0.6429 | 0.7583 | 0.9526 | 1.0000 |
| oom-02/agg_off_rag_on/r1 | baseline_n12 | oom-02 | agg_off_rag_on | 1 | 8 (2+6) | 0.7692 | 0.7921 | 0.9762 | 0.0000 |
| imagepull-01/agg_on_rag_on/r1 | baseline_n12 | imagepull-01 | agg_on_rag_on | 1 | 11 (4+7) | 0.7500 | 0.7891 | 0.7878 | 0.0000 |
| pvc-01/agg_off_rag_on/r1 | baseline_n12 | pvc-01 | agg_off_rag_on | 1 | 9 (3+6) | 1.0000 | 0.5830 | 0.9094 | 1.0000 |
| lag-01/agg_on_rag_on/r2 | baseline_n12 | lag-01 | agg_on_rag_on | 2 | 9 (2+7) | 1.0000 | 0.6030 | 1.0000 | 1.0000 |
| lag-02/agg_off_rag_on/r2 | baseline_n12 | lag-02 | agg_off_rag_on | 2 | 11 (3+8) | 0.8182 | 0.6773 | 0.6114 | 1.0000 |
| ttft-02/agg_on_rag_on/r1 | baseline_n12 | ttft-02 | agg_on_rag_on | 1 | 16 (5+11) | 1.0000 | 0.5578 | 0.3883 | 1.0000 |
| http5xx-02/agg_off_rag_on/r1 | baseline_n12 | http5xx-02 | agg_off_rag_on | 1 | 11 (5+6) | 1.0000 | 0.4170 | 0.7108 | 1.0000 |
| pending-01/agg_off_rag_on/r3 | expansion_n12 | pending-01 | agg_off_rag_on | 3 | 10 (4+6) | 1.0000 | 0.8183 | 0.8917 | 1.0000 |
| pending-02/agg_on_rag_on/r3 | expansion_n12 | pending-02 | agg_on_rag_on | 3 | 8 (2+6) | 0.6667 | 0.7288 | 0.5317 | 1.0000 |
| crashloop-01/agg_off_rag_on/r3 | expansion_n12 | crashloop-01 | agg_off_rag_on | 3 | 9 (3+6) | ERR | 0.5973 | 0.8955 | 1.0000 |
| crashloop-02/agg_on_rag_on/r3 | expansion_n12 | crashloop-02 | agg_on_rag_on | 3 | 7 (3+4) | 0.8889 | 0.5930 | 0.7929 | 1.0000 |
| oom-01/agg_off_rag_on/r3 | expansion_n12 | oom-01 | agg_off_rag_on | 3 | 14 (4+10) | ERR | 0.7572 | 0.8558 | 0.0000 |
| oom-02/agg_on_rag_on/r3 | expansion_n12 | oom-02 | agg_on_rag_on | 3 | 7 (2+5) | 0.6364 | 0.7879 | 0.8542 | 0.0000 |
| imagepull-01/agg_off_rag_on/r3 | expansion_n12 | imagepull-01 | agg_off_rag_on | 3 | 10 (4+6) | 0.7500 | 0.7897 | 0.8153 | 1.0000 |
| pvc-01/agg_on_rag_on/r3 | expansion_n12 | pvc-01 | agg_on_rag_on | 3 | 10 (3+7) | 0.9167 | 0.6200 | 0.7714 | 1.0000 |
| imagepull-02/agg_off_rag_on/r2 | expansion_n12 | imagepull-02 | agg_off_rag_on | 2 | 9 (4+5) | 1.0000 | 0.7907 | 0.7361 | 1.0000 |
| pvc-02/agg_on_rag_on/r2 | expansion_n12 | pvc-02 | agg_on_rag_on | 2 | 9 (2+7) | 0.7000 | 0.6702 | 0.6681 | 1.0000 |
| ttft-01/agg_off_rag_on/r1 | expansion_n12 | ttft-01 | agg_off_rag_on | 1 | 11 (3+8) | 0.4167 | 0.4827 | 0.3826 | 1.0000 |
| http5xx-01/agg_on_rag_on/r2 | expansion_n12 | http5xx-01 | agg_on_rag_on | 2 | 10 (4+6) | ERR | 0.4415 | 0.6272 | 1.0000 |

## Errors

- crashloop-01/agg_off_rag_on/r3 / faithfulness: IncompleteOutputException: The output is incomplete due to a max_tokens length limit.
- oom-01/agg_off_rag_on/r3 / faithfulness: IncompleteOutputException: The output is incomplete due to a max_tokens length limit.
- http5xx-01/agg_on_rag_on/r2 / faithfulness: IncompleteOutputException: The output is incomplete due to a max_tokens length limit.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
.venv\Scripts\python.exe eval\ragas\build_dataset.py
logs\ragas-venv\Scripts\python.exe eval\ragas\run_ragas.py
```

Raw metrics, per-call reasons and prompt hashes: `results.json`, `judge_config.json`.

