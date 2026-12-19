# RAGAS subset — real `ragas` metrics on 12 RAG-on E2 answers (2026-12-19)

Run: `ragas-subset-2026-12-19-r2` · started 2026-12-19T12:18:42.013006Z · completed 2026-12-19T12:19:39.671136Z

## What ran

- **Real RAGAS package**: `ragas==0.4.4`, Python 3.10.11, isolated venv `logs/ragas-venv` (does not touch `.venv`).
- **Judge LLM**: `deepseek-chat` at `https://api.deepseek.com/v1` via `ragas.llms.llm_factory` (instructor adapter); API key read from gitignored `.env`, never logged.
- **Answer-relevancy embeddings**: all-MiniLM-L6-v2 (ONNX, local CPU via Chroma DefaultEmbeddingFunction from the project .venv)
- **Metrics**: faithfulness, answer_relevancy, context_precision, context_recall (RAGAS 0.4.4 `ragas.metrics.collections`).
- **Samples**: 12 high-quality RAG-on answers from E2-final (`eval/results/agent_runs.jsonl`), covering all 8 fault classes, both aggregation arms, rounds 1–2.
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
| faithfulness | 12 | 0.8204 | 0.8712 | 0.5 | 1.0 | 0.1808 |
| answer_relevancy | 12 | 0.6738 | 0.7264 | 0.4107 | 0.7891 | 0.1181 |
| context_precision | 12 | 0.67 | 0.6278 | 0.3381 | 0.9526 | 0.1882 |
| context_recall | 12 | 0.9167 | 1.0 | 0.0 | 1.0 | 0.2764 |

## Per-sample results

| sample | scenario | arm | round | contexts (sections+evidence) | faithfulness | answer_relevancy | context_precision | context_recall |
|---|---|---|---|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | pending-01 | agg_on_rag_on | 1 | 12 (4+8) | 0.8333 | 0.7820 | 0.6441 | 1.0000 |
| pending-02/agg_off_rag_on/r2 | pending-02 | agg_off_rag_on | 2 | 10 (2+8) | 0.9091 | 0.7288 | 0.5903 | 1.0000 |
| crashloop-01/agg_on_rag_on/r1 | crashloop-01 | agg_on_rag_on | 1 | 8 (3+5) | 0.6667 | 0.7240 | 0.4778 | 1.0000 |
| crashloop-02/agg_off_rag_on/r2 | crashloop-02 | agg_off_rag_on | 2 | 10 (3+7) | 1.0000 | 0.7694 | 0.5524 | 1.0000 |
| oom-01/agg_on_rag_on/r2 | oom-01 | agg_on_rag_on | 2 | 9 (2+7) | 0.6429 | 0.7583 | 0.9526 | 1.0000 |
| oom-02/agg_off_rag_on/r1 | oom-02 | agg_off_rag_on | 1 | 8 (2+6) | 0.6923 | 0.7879 | 0.9429 | 0.0000 |
| imagepull-01/agg_on_rag_on/r1 | imagepull-01 | agg_on_rag_on | 1 | 11 (4+7) | 0.5000 | 0.7891 | 0.3381 | 1.0000 |
| pvc-01/agg_off_rag_on/r1 | pvc-01 | agg_off_rag_on | 1 | 9 (3+6) | 1.0000 | 0.6376 | 0.9094 | 1.0000 |
| lag-01/agg_on_rag_on/r2 | lag-01 | agg_on_rag_on | 2 | 9 (2+7) | 1.0000 | 0.6030 | 0.7968 | 1.0000 |
| lag-02/agg_off_rag_on/r2 | lag-02 | agg_off_rag_on | 2 | 11 (3+8) | 0.6000 | 0.5503 | 0.6114 | 1.0000 |
| ttft-02/agg_on_rag_on/r1 | ttft-02 | agg_on_rag_on | 1 | 16 (5+11) | 1.0000 | 0.5448 | 0.5139 | 1.0000 |
| http5xx-02/agg_off_rag_on/r1 | http5xx-02 | agg_off_rag_on | 1 | 11 (5+6) | 1.0000 | 0.4107 | 0.7108 | 1.0000 |

## Errors

None — all metric calls succeeded.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
.venv\Scripts\python.exe eval\ragas\build_dataset.py
logs\ragas-venv\Scripts\python.exe eval\ragas\run_ragas.py
```

Raw metrics, per-call reasons and prompt hashes: `results.json`, `judge_config.json`.

