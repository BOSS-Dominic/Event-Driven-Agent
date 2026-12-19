# Dense vs hybrid retrieval comparison (2026-12-20)

Generated: 2026-12-19T14:36:25.530169Z · run `retrieval-hybrid-2026-12-20`

## Setup

- Corpus: **217 chunks / 19 sources** (current working tree snapshot; this supersedes the 214-chunk snapshot used by the 2026-12-19 top-k/RAGAS runs).
- Embedding: all-MiniLM-L6-v2 (ONNX, Chroma default); ONNX intra-op threads: `12` (auto = clamp(logical_cpus // 4, 1, 8)); query LRU cache size 256.
- Queries: 33 from `eval/ragas/queries_topk.json` ({'test': 17, 'agent_e2': 16, 'extra': 6}) + 6 extra platform-runbook queries; top_k=5; 3 warm repeats.
- Each mode: warm-up (excluded) -> cold pass (first time each query is seen, cache miss) -> warm pass (cache hit). Quality metrics are computed from the warm pass; ranks/citations are identical on cache hits.
- Modes: dense cosine; hybrid RRF (k=60, dense 1.0 / BM25 1.0); hybrid RRF (BM25 weight 0.5); hybrid weighted (dense cosine + BM25 normalised to the pool max, weights 1.0/1.0).
- Chroma: fresh index at `I:\DATA\学习\个人项目\event-driven-agent\logs\rag-eval\hybrid\chroma` (collection `edap_runbooks_hybrid_eval`).
- Qdrant: fresh index at `I:\DATA\学习\个人项目\event-driven-agent\logs\rag-eval\hybrid\qdrant` / `http://127.0.0.1:6333` (collection `edap_runbooks_hybrid_eval`; deleted after the run).

## 33-query comparison (source hit@5, MRR, agent citation hit@5, latency)

`source_hit@5` / `source_mrr`: expected runbook file in top-5 and its reciprocal rank. `citation_hit@5` / `citation_mrr`: a runbook section cited by the E2 answer appears in top-5 (16 agent queries only; the 17 test queries have file-level qrels only). Latency is per `search()` call including query embedding: `cold` = first time that query is seen (embedding cache miss), `warm` = repeated query (cache hit).

### chroma

| mode | subset | n | source hit@5 | source MRR | citation hit@5 | citation MRR | cold mean / p95 ms | warm mean / p95 ms |
|---|---|---|---|---|---|---|---|---|
| dense | all | 39 | 1.000 | 0.983 | 1.000 | 0.786 | 20.4 / 25.8 | 1.9 / 2.2 |
| dense | test | 17 | 1.000 | 0.961 | n/a | n/a | 20.4 / 22.6 | 1.8 / 1.9 |
| dense | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.786 | 20.3 / 28.4 | 1.9 / 2.2 |
| dense | extra | 6 | 1.000 | 1.000 | n/a | n/a | 20.7 / 21.7 | 1.9 / 2.3 |
| hybrid_rrf | all | 39 | 1.000 | 0.983 | 1.000 | 0.786 | 22.1 / 28.1 | 3.2 / 3.4 |
| hybrid_rrf | test | 17 | 1.000 | 0.961 | n/a | n/a | 22.6 / 24.2 | 3.2 / 3.4 |
| hybrid_rrf | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.786 | 21.5 / 31.1 | 3.2 / 3.5 |
| hybrid_rrf | extra | 6 | 1.000 | 1.000 | n/a | n/a | 22.3 / 22.9 | 3.2 / 3.3 |
| hybrid_rrf_bm25_0.5 | all | 39 | 1.000 | 0.983 | 1.000 | 0.755 | 20.6 / 22.6 | 3.2 / 3.5 |
| hybrid_rrf_bm25_0.5 | test | 17 | 1.000 | 0.961 | n/a | n/a | 21.5 / 22.0 | 3.2 / 3.5 |
| hybrid_rrf_bm25_0.5 | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.755 | 19.4 / 22.8 | 3.3 / 3.5 |
| hybrid_rrf_bm25_0.5 | extra | 6 | 1.000 | 1.000 | n/a | n/a | 21.1 / 21.4 | 3.2 / 3.3 |
| hybrid_weighted | all | 39 | 1.000 | 0.983 | 1.000 | 0.714 | 21.1 / 23.2 | 3.4 / 3.9 |
| hybrid_weighted | test | 17 | 1.000 | 0.961 | n/a | n/a | 21.5 / 22.6 | 3.5 / 3.9 |
| hybrid_weighted | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.714 | 20.1 / 23.2 | 3.4 / 3.9 |
| hybrid_weighted | extra | 6 | 1.000 | 1.000 | n/a | n/a | 22.4 / 23.4 | 3.3 / 3.5 |

Per-mode cache effect (all 33+6 queries):

| mode | cache hits | cache misses | cold mean ms | warm mean ms | warm p95 ms | speedup cold->warm |
|---|---|---|---|---|---|---|
| dense | 119 | 37 | 20.4 | 1.9 | 2.3 | 10.98x |
| hybrid_rrf | 119 | 37 | 22.1 | 3.2 | 3.7 | 6.87x |
| hybrid_rrf_bm25_0.5 | 119 | 37 | 20.6 | 3.2 | 3.7 | 6.33x |
| hybrid_weighted | 119 | 37 | 21.1 | 3.4 | 4.1 | 6.15x |

### Hybrid delta vs dense (33+6 queries)

| mode | source rank improved / worsened | citation rank improved / worsened | top-1 citation changed | expected citation gained / lost |
|---|---|---|---|---|
| hybrid_rrf | 0 / 0 | 2 / 2 | 9 | 0 / 0 |
| hybrid_rrf_bm25_0.5 | 0 / 0 | 1 / 2 | 7 | 0 / 0 |
| hybrid_weighted | 0 / 0 | 3 / 5 | 16 | 0 / 0 |

Top-1 citation changes vs dense:

| mode | query id | dense top-1 | mode top-1 | dense source rank | mode source rank |
|---|---|---|---|---|---|
| hybrid_rrf | test-12 | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | runbooks/vllm/ttft-degradation.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf | agent-pending-02 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Evidence checklist | 1 | 1 |
| hybrid_rrf | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_rrf | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_rrf_bm25_0.5 | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |
| hybrid_weighted | test-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-03 | runbooks/kubernetes/crashloopbackoff.md#Variant A: bad command or configuration | runbooks/kubernetes/crashloopbackoff.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-09 | runbooks/kubernetes/pvc-pending.md#Variant B: access mode cannot be satisfied | runbooks/kubernetes/pvc-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-10 | runbooks/kafka/consumer-lag.md#Symptoms and alerts | runbooks/kafka/consumer-lag.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-12 | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | runbooks/vllm/ttft-degradation.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-16 | runbooks/operations/capacity-planning.md#Example 1: steady traffic with headroom | runbooks/operations/capacity-planning.md#Formula | 1 | 1 |
| hybrid_weighted | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | agent-pending-02 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Evidence checklist | 1 | 1 |
| hybrid_weighted | agent-crashloop-01 | runbooks/kubernetes/crashloopbackoff.md#Symptoms and alerts | runbooks/kubernetes/crashloopbackoff.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | agent-pvc-02 | runbooks/kubernetes/pvc-pending.md#Variant B: access mode cannot be satisfied | runbooks/kubernetes/pvc-pending.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_weighted | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |

### qdrant

| mode | subset | n | source hit@5 | source MRR | citation hit@5 | citation MRR | cold mean / p95 ms | warm mean / p95 ms |
|---|---|---|---|---|---|---|---|---|
| dense | all | 39 | 1.000 | 0.983 | 1.000 | 0.786 | 48.6 / 84.7 | 39.3 / 65.1 |
| dense | test | 17 | 1.000 | 0.961 | n/a | n/a | 47.7 / 71.0 | 40.5 / 62.6 |
| dense | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.786 | 47.4 / 89.0 | 37.9 / 56.5 |
| dense | extra | 6 | 1.000 | 1.000 | n/a | n/a | 54.5 / 78.7 | 39.1 / 72.4 |
| hybrid_rrf | all | 39 | 1.000 | 0.983 | 1.000 | 0.786 | 81.8 / 117.9 | 61.1 / 82.2 |
| hybrid_rrf | test | 17 | 1.000 | 0.961 | n/a | n/a | 83.7 / 108.0 | 66.0 / 82.8 |
| hybrid_rrf | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.786 | 85.5 / 119.5 | 55.0 / 81.1 |
| hybrid_rrf | extra | 6 | 1.000 | 1.000 | n/a | n/a | 66.3 / 89.5 | 63.5 / 80.1 |
| hybrid_rrf_bm25_0.5 | all | 39 | 1.000 | 0.983 | 1.000 | 0.755 | 75.5 / 110.3 | 59.3 / 83.1 |
| hybrid_rrf_bm25_0.5 | test | 17 | 1.000 | 0.961 | n/a | n/a | 78.9 / 126.1 | 60.8 / 89.4 |
| hybrid_rrf_bm25_0.5 | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.755 | 71.8 / 96.8 | 53.7 / 71.7 |
| hybrid_rrf_bm25_0.5 | extra | 6 | 1.000 | 1.000 | n/a | n/a | 76.2 / 96.9 | 70.2 / 87.4 |
| hybrid_weighted | all | 39 | 1.000 | 0.983 | 1.000 | 0.714 | 73.5 / 103.1 | 55.1 / 77.0 |
| hybrid_weighted | test | 17 | 1.000 | 0.961 | n/a | n/a | 74.5 / 107.0 | 57.4 / 86.4 |
| hybrid_weighted | agent_e2 | 16 | 1.000 | 1.000 | 1.000 | 0.714 | 68.3 / 97.5 | 48.7 / 73.0 |
| hybrid_weighted | extra | 6 | 1.000 | 1.000 | n/a | n/a | 84.6 / 95.1 | 65.5 / 72.8 |

Per-mode cache effect (all 33+6 queries):

| mode | cache hits | cache misses | cold mean ms | warm mean ms | warm p95 ms | speedup cold->warm |
|---|---|---|---|---|---|---|
| dense | 119 | 37 | 48.6 | 39.3 | 70.9 | 1.24x |
| hybrid_rrf | 119 | 37 | 81.7 | 61.1 | 103.2 | 1.34x |
| hybrid_rrf_bm25_0.5 | 119 | 37 | 75.5 | 59.3 | 106.0 | 1.27x |
| hybrid_weighted | 119 | 37 | 73.5 | 55.1 | 93.2 | 1.33x |

### Hybrid delta vs dense (33+6 queries)

| mode | source rank improved / worsened | citation rank improved / worsened | top-1 citation changed | expected citation gained / lost |
|---|---|---|---|---|
| hybrid_rrf | 0 / 0 | 2 / 2 | 9 | 0 / 0 |
| hybrid_rrf_bm25_0.5 | 0 / 0 | 1 / 2 | 7 | 0 / 0 |
| hybrid_weighted | 0 / 0 | 3 / 5 | 16 | 0 / 0 |

Top-1 citation changes vs dense:

| mode | query id | dense top-1 | mode top-1 | dense source rank | mode source rank |
|---|---|---|---|---|---|
| hybrid_rrf | test-12 | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | runbooks/vllm/ttft-degradation.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf | agent-pending-02 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Evidence checklist | 1 | 1 |
| hybrid_rrf | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_rrf | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_rrf_bm25_0.5 | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_rrf_bm25_0.5 | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |
| hybrid_weighted | test-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-03 | runbooks/kubernetes/crashloopbackoff.md#Variant A: bad command or configuration | runbooks/kubernetes/crashloopbackoff.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-09 | runbooks/kubernetes/pvc-pending.md#Variant B: access mode cannot be satisfied | runbooks/kubernetes/pvc-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-10 | runbooks/kafka/consumer-lag.md#Symptoms and alerts | runbooks/kafka/consumer-lag.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-12 | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | runbooks/vllm/ttft-degradation.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | test-16 | runbooks/operations/capacity-planning.md#Example 1: steady traffic with headroom | runbooks/operations/capacity-planning.md#Formula | 1 | 1 |
| hybrid_weighted | agent-pending-01 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | agent-pending-02 | runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU | runbooks/kubernetes/pod-pending.md#Evidence checklist | 1 | 1 |
| hybrid_weighted | agent-crashloop-01 | runbooks/kubernetes/crashloopbackoff.md#Symptoms and alerts | runbooks/kubernetes/crashloopbackoff.md#Diagnosis steps | 1 | 1 |
| hybrid_weighted | agent-pvc-02 | runbooks/kubernetes/pvc-pending.md#Variant B: access mode cannot be satisfied | runbooks/kubernetes/pvc-pending.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-lag-01 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-lag-02 | runbooks/kafka/consumer-lag.md#Variant A: slow consumer | runbooks/kafka/consumer-lag.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-ttft-01 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | agent-ttft-02 | runbooks/vllm/ttft-degradation.md#Evidence checklist | runbooks/vllm/ttft-degradation.md#Symptoms and alerts | 1 | 1 |
| hybrid_weighted | platform-retry | runbooks/operations/platform-aggregator-retry-errors.md#Evidence to capture | runbooks/operations/platform-aggregator-retry-errors.md#Diagnosis | 1 | 1 |
| hybrid_weighted | platform-stalled | runbooks/operations/platform-aggregator-stalled.md#Verification / resolution | runbooks/operations/platform-aggregator-stalled.md#Response | 1 | 1 |

## Evidence-gate calibration (dense top scores)

Default `RAG_GATE_MIN_SCORE` = **0.45**. In-corpus queries (33+6): min 0.551533, p05 0.6056, p50 0.7283, max 0.839362.

| threshold | in-corpus gated (of 39) | in-corpus gated ids | negatives not gated (of 6) | negatives not gated ids |
|---|---|---|---|---|
| 0.30 | 0 | — | 3 | neg-billing, neg-postgres, neg-rag-gap |
| 0.35 | 0 | — | 2 | neg-billing, neg-rag-gap |
| 0.40 | 0 | — | 2 | neg-billing, neg-rag-gap |
| 0.45 | 0 | — | 1 | neg-rag-gap |
| 0.50 | 0 | — | 1 | neg-rag-gap |

Negative (out-of-corpus) query scores:

| negative id | query | dense top score | top citation |
|---|---|---|---|
| neg-sourdough | how to bake sourdough bread at home | 0.1106 | runbooks/kafka/consumer-lag.md#Diagnosis steps |
| neg-billing | kubernetes cluster cost optimization billing invoice | 0.4193 | runbooks/operations/platform-agent-executor-consumer-down.md#Diagnosis |
| neg-postgres | configure postgres streaming replication slots | 0.3376 | docs/architecture.md#Kafka topics |
| neg-quantum | quantum computing qubit error correction surface code | 0.2753 | reports/vllm/rtx5070ti-qwen1.5b-2026-10-29.md#Capacity-planning inputs derived from this run |
| neg-vacation | employee vacation policy and parental leave | 0.1414 | runbooks/kubernetes/pvc-pending.md#Resolution |
| neg-rag-gap | KubeNodeDiskIOJitter disk I/O jitter on aiops-worker node | 0.5352 | runbooks/operations/platform-agent-executor-consumer-down.md#Diagnosis |

## Recommendation

- chroma/hybrid_rrf: TIE vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7865 vs 0.7865; top-1 changed 9, expected citations gained/lost 0/0; warm latency 3.2 ms vs 1.9 ms).
- chroma/hybrid_rrf_bm25_0.5: HURTS vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7552 vs 0.7865; top-1 changed 7, expected citations gained/lost 0/0; warm latency 3.2 ms vs 1.9 ms).
- chroma/hybrid_weighted: HURTS vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7135 vs 0.7865; top-1 changed 16, expected citations gained/lost 0/0; warm latency 3.4 ms vs 1.9 ms).
- qdrant/hybrid_rrf: TIE vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7865 vs 0.7865; top-1 changed 9, expected citations gained/lost 0/0; warm latency 61.1 ms vs 39.3 ms).
- qdrant/hybrid_rrf_bm25_0.5: HURTS vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7552 vs 0.7865; top-1 changed 7, expected citations gained/lost 0/0; warm latency 59.3 ms vs 39.3 ms).
- qdrant/hybrid_weighted: HURTS vs dense on the 33 queries (source hit 1.000 vs 1.000, source MRR 0.983 vs 0.983, citation hit 1.0 vs 1.0, citation MRR 0.7135 vs 0.7865; top-1 changed 16, expected citations gained/lost 0/0; warm latency 55.1 ms vs 39.3 ms).
- Default decision: keep **dense** unless a hybrid mode improves the 33-query source/citation hit and MRR without hurting any of them or adding meaningful latency; see the per-backend verdicts above and the extra platform-query rows.

## Raw artifacts

- JSON: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\retrieval-hybrid-2026-12-20.json`
- MD: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\retrieval-hybrid-2026-12-20.md`
- Query set: `eval/ragas/queries_topk.json` + `EXTRA_QUERIES` in `eval/ragas/run_hybrid_eval.py`

