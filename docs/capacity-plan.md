# Capacity-planning scenario (real agent + real calculator)

_Verified 2026-12-19, prompt `2026-12-19.1`, model `deepseek-chat`, RAG on.
Artefact: `eval/results/capacity_plan.json`; script: `eval/capacity_plan.py`._

The request (in the incident's `user_request`, type `capacity_plan`):

> Plan for 30 QPS at 300 tokens/request with 20% headroom. Per-replica
> throughput 14,427.8 tokens/s from
> `reports/vllm/rtx5070ti-qwen1.5b-2026-10-29.md`; KV cache needed 40 GB,
> 16 GB per replica; current deployment 1 replica. How many replicas and what
> is the bottleneck?

The agent used the real MCP/gRPC tool chain and the RAG runbook, then produced:

- **Calculator call:** `calculate_capacity(target_qps=30, tokens_per_request=300,
  per_replica_tokens_per_second=14427.8, headroom_percent=20,
  current_replicas=1, kv_cache_gb_needed=40, kv_cache_gb_per_replica=16)`.
- **Result:** throughput says `ceil(30×300×1.2 / 14427.8) = 1` replica; KV cache
  says `ceil(40/16) = 3` replicas; recommendation = `max(1,3) = 3`; current 1 is
  **below** the recommendation. **Bottleneck: KV cache, not throughput.**
- **Citations:** the benchmark report (`14,427.8 tok/s`, and its warning not to
  extrapolate TTFT above concurrency 32) and the capacity-planning runbook.
- **Actions:** propose scaling 1 → 3 replicas and re-run the benchmark at the
  target concurrency, both with `requires_approval=true`; no write was executed.
- **Checks:** `calculate_capacity_used`, `recommendation_3_replicas`,
  `mentions_kv_cache_bottleneck`, `cites_benchmark`, `cites_runbook`,
  `current_1_below` — all true. Step budget used: see the artefact.

This is the second scenario required in the roadmap (`capacity_plan`), separate
from the 16 fault scenarios. The calculator implementation and example formulas
are in `runbooks/operations/capacity-planning.md`.
