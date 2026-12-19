# RAGAS subset — real `ragas` metrics on 24 RAG-on E2 answers (2026-12-20-r2)

Run: `ragas-subset-2026-12-20-r2` · started 2026-12-19T14:26:53.147341Z · completed 2026-12-19T14:28:33.100310Z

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
| faithfulness | 23 | 0.7908 | 0.8333 | 0.4 | 1.0 | 0.2001 |
| answer_relevancy | 24 | 0.6663 | 0.7264 | 0.3876 | 0.8211 | 0.1296 |
| context_precision | 24 | 0.7248 | 0.7429 | 0.3826 | 1.0 | 0.1883 |
| context_recall | 24 | 0.8333 | 1.0 | 0.0 | 1.0 | 0.3727 |

## Per-sample results

| sample | group | scenario | arm | round | contexts (sections+evidence) | faithfulness | answer_relevancy | context_precision | context_recall |
|---|---|---|---|---|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | baseline_n12 | pending-01 | agg_on_rag_on | 1 | 12 (4+8) | 0.8333 | 0.7820 | 0.6363 | 1.0000 |
| pending-02/agg_off_rag_on/r2 | baseline_n12 | pending-02 | agg_off_rag_on | 2 | 10 (2+8) | 0.6364 | 0.7288 | 0.5903 | 1.0000 |
| crashloop-01/agg_on_rag_on/r1 | baseline_n12 | crashloop-01 | agg_on_rag_on | 1 | 8 (3+5) | 0.4000 | 0.7240 | 0.4778 | 1.0000 |
| crashloop-02/agg_off_rag_on/r2 | baseline_n12 | crashloop-02 | agg_off_rag_on | 2 | 10 (3+7) | 1.0000 | 0.7694 | 0.5152 | 1.0000 |
| oom-01/agg_on_rag_on/r2 | baseline_n12 | oom-01 | agg_on_rag_on | 2 | 9 (2+7) | 0.6429 | 0.7583 | 0.9526 | 1.0000 |
| oom-02/agg_off_rag_on/r1 | baseline_n12 | oom-02 | agg_off_rag_on | 1 | 8 (2+6) | 0.7692 | 0.7879 | 0.9429 | 0.0000 |
| imagepull-01/agg_on_rag_on/r1 | baseline_n12 | imagepull-01 | agg_on_rag_on | 1 | 11 (4+7) | 0.5833 | 0.7891 | 0.5079 | 1.0000 |
| pvc-01/agg_off_rag_on/r1 | baseline_n12 | pvc-01 | agg_off_rag_on | 1 | 9 (3+6) | 1.0000 | 0.6268 | 0.9094 | 1.0000 |
| lag-01/agg_on_rag_on/r2 | baseline_n12 | lag-01 | agg_on_rag_on | 2 | 9 (2+7) | 1.0000 | 0.6126 | 1.0000 | 1.0000 |
| lag-02/agg_off_rag_on/r2 | baseline_n12 | lag-02 | agg_off_rag_on | 2 | 11 (3+8) | 0.8182 | 0.5246 | 0.6114 | 1.0000 |
| ttft-02/agg_on_rag_on/r1 | baseline_n12 | ttft-02 | agg_on_rag_on | 1 | 16 (5+11) | 1.0000 | 0.5578 | 0.7496 | 1.0000 |
| http5xx-02/agg_off_rag_on/r1 | baseline_n12 | http5xx-02 | agg_off_rag_on | 1 | 11 (5+6) | 1.0000 | 0.3876 | 0.9377 | 1.0000 |
| pending-01/agg_off_rag_on/r3 | expansion_n12 | pending-01 | agg_off_rag_on | 3 | 10 (4+6) | 1.0000 | 0.8211 | 0.8968 | 1.0000 |
| pending-02/agg_on_rag_on/r3 | expansion_n12 | pending-02 | agg_on_rag_on | 3 | 8 (2+6) | 0.6667 | 0.7288 | 0.5317 | 1.0000 |
| crashloop-01/agg_off_rag_on/r3 | expansion_n12 | crashloop-01 | agg_off_rag_on | 3 | 9 (3+6) | 0.4545 | 0.4997 | 0.9500 | 1.0000 |
| crashloop-02/agg_on_rag_on/r3 | expansion_n12 | crashloop-02 | agg_on_rag_on | 3 | 7 (3+4) | 0.8889 | 0.5778 | 0.4429 | 1.0000 |
| oom-01/agg_off_rag_on/r3 | expansion_n12 | oom-01 | agg_off_rag_on | 3 | 14 (4+10) | ERR | 0.7572 | 0.8558 | 0.0000 |
| oom-02/agg_on_rag_on/r3 | expansion_n12 | oom-02 | agg_on_rag_on | 3 | 7 (2+5) | 0.6364 | 0.7879 | 0.8542 | 0.0000 |
| imagepull-01/agg_off_rag_on/r3 | expansion_n12 | imagepull-01 | agg_off_rag_on | 3 | 10 (4+6) | 0.8333 | 0.7897 | 0.8976 | 0.0000 |
| pvc-01/agg_on_rag_on/r3 | expansion_n12 | pvc-01 | agg_on_rag_on | 3 | 10 (3+7) | 0.9091 | 0.6309 | 0.7714 | 1.0000 |
| imagepull-02/agg_off_rag_on/r2 | expansion_n12 | imagepull-02 | agg_off_rag_on | 2 | 9 (4+5) | 1.0000 | 0.7907 | 0.7361 | 1.0000 |
| pvc-02/agg_on_rag_on/r2 | expansion_n12 | pvc-02 | agg_on_rag_on | 2 | 9 (2+7) | 0.7000 | 0.6751 | 0.6681 | 1.0000 |
| ttft-01/agg_off_rag_on/r1 | expansion_n12 | ttft-01 | agg_off_rag_on | 1 | 11 (3+8) | 0.4167 | 0.4421 | 0.3826 | 1.0000 |
| http5xx-01/agg_on_rag_on/r2 | expansion_n12 | http5xx-01 | agg_on_rag_on | 2 | 10 (4+6) | 1.0000 | 0.4415 | 0.5768 | 1.0000 |

## Errors

- oom-01/agg_off_rag_on/r3 / faithfulness: IncompleteOutputException: The output is incomplete due to a max_tokens length limit.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
.venv\Scripts\python.exe eval\ragas\build_dataset.py
logs\ragas-venv\Scripts\python.exe eval\ragas\run_ragas.py
```

Raw metrics, per-call reasons and prompt hashes: `results.json`, `judge_config.json`.

