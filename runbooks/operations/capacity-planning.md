# Capacity Planning Runbook

## When to use

The platform team asks how many vLLM replicas are needed for a target QPS or a
new model/GPU, or asks whether the current deployment can absorb a traffic
increase. There is no outage alert for this workflow; the `capacity_plan`
scenario starts from a request such as "plan capacity for 80 QPS at 300
tokens/request with 20% headroom".

## Formula

The deterministic calculator is the `calculate_capacity` MCP tool (backed by
the gRPC tool-service). It uses:

1. `required_tokens_per_second = target_qps × tokens_per_request`
2. `with_headroom = required_tokens_per_second × (1 + headroom_percent / 100)`
3. `replicas = ceil(with_headroom / per_replica_tokens_per_second)`
4. If `kv_cache_gb_needed` is supplied:
   `kv_replicas = ceil(kv_cache_gb_needed / kv_cache_gb_per_replica)` and the
   recommendation is `max(replicas, kv_replicas)`.
5. If `current_replicas` is supplied, the tool states whether the current
   deployment matches, is below, or exceeds the recommendation.

`per_replica_tokens_per_second` must come from a benchmark or runbook, not from
intuition. The tool returns the formula and numbers as evidence, so the agent
can cite the recommendation instead of inventing a replica count.

## Inputs from the benchmark report

`reports/vllm/rtx5070ti-qwen1.5b-2026-10-29.md` records a real run on the RTX
5070 Ti Laptop GPU with Qwen2.5-1.5B-Instruct:

- At concurrency 32: **46.1 QPS**, **14,427.8 total tokens/s** (2,302.8 output
  tok/s), TTFT P95 **0.125 s**, 0 errors.
- Above concurrency 32 the queueing curve should be re-measured; do not
  extrapolate linearly.
- Use the measured tokens/request of the target deployment. The benchmark's
  average was 14,427.8 / 46.1 ≈ 313 tokens/request (prompt + output).

## Worked examples

### Example 1: steady traffic with headroom

Target 80 QPS, 300 tokens/request, 14,427.8 tokens/s per replica, 20% headroom:

- required = 80 × 300 = 24,000 tokens/s
- with headroom = 28,800 tokens/s
- replicas = ceil(28,800 / 14,427.8) = **2 replicas**

### Example 2: KV-cache bound

Target 30 QPS, 300 tokens/request, 14,427.8 tokens/s per replica, 20% headroom,
40 GB KV-cache needed, 16 GB per replica:

- throughput says ceil(10,800 / 14,427.8) = 1 replica
- KV cache says ceil(40 / 16) = **3 replicas**
- recommendation = max(1, 3) = **3 replicas**, driven by the KV-cache constraint

### Example 3: current deployment check

If the recommendation is 4 and the current deployment has 2 replicas, the tool
reports "current replicas 2 is below the recommendation (4); scale up". If the
current deployment has 6, it says headroom may be recovered, but do not scale
down during an active incident.

## Diagnosis and evidence rules

- Always state the assumption set (QPS, tokens/request, per-replica throughput,
  headroom, current replicas, KV-cache inputs) and cite the benchmark report or
  runbook that supplied the throughput number.
- Do not present a replica count without the formula inputs; a number without
  assumptions is not evidence.
- Treat a scaling recommendation as a proposal: the executor's approval flow
  must authorise any actual scale operation. The agent never executes scaling.
- If the workload is TTFT-sensitive, check the benchmark's TTFT at the target
  concurrency; a throughput-only recommendation can still violate the latency
  SLO.

## Evidence checklist

Cite `calculate_capacity` output (recommended replicas plus the explanation
string) and the benchmark/runbook source for the per-replica throughput. If no
benchmark exists for the target model/GPU, say the throughput assumption is
missing and return `insufficient_evidence` rather than guessing.
