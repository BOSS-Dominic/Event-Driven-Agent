# vLLM TTFT Degradation Runbook

## Symptoms and alerts

Users or the vLLM gateway observe high time-to-first-token (TTFT) or a rising
TTFT P95. The alert `VLLMTTFTDegradation` watches the vLLM Prometheus histogram
`vllm:time_to_first_token_seconds_bucket` and fires when the P95 over the
current window exceeds the configured threshold. TTFT measures queueing plus
prefill; it is **not** the same as end-to-end latency or TPOT.

Useful vLLM metrics:

| Metric | Meaning |
|---|---|
| `vllm:time_to_first_token_seconds_bucket` | TTFT histogram; compute `histogram_quantile(0.95, sum by (le) (rate(...[5m])))` |
| `vllm:num_requests_running` | requests currently executing (decode/prefill) |
| `vllm:num_requests_waiting` | requests queued before scheduling |
| `vllm:num_requests_waiting_by_reason` | queue split by reason (`capacity`, `deferred`) |
| `vllm:kv_cache_usage_perc` | KV-cache / GPU cache utilization (0–1) |
| `vllm:num_preemptions_total` | KV-cache preemptions (rises under cache pressure) |
| `vllm:prompt_tokens_total` / `vllm:generation_tokens_total` | throughput counters |

**Metric-name note (vLLM v0.31, observed live):** the KV-cache gauge is
`vllm:kv_cache_usage_perc`. Older releases/docs used `vllm:gpu_cache_usage_perc`,
which v0.31 does not emit; if a query returns no data, list the metrics with
`{__name__=~"vllm:.*"}` before concluding the evidence is unavailable. Also make
sure vLLM was not started with `--disable-log-stats`: on v0.31 that disables
engine stats and Prometheus metrics (only Python/process metrics remain).

## Variant A: concurrency queueing

A traffic burst pushes concurrency above what the replica can schedule. Running
requests are at capacity and `vllm:num_requests_waiting` rises; TTFT grows with
queue wait time while GPU cache usage may still be moderate. The benchmark
report in `reports/vllm/` is the reference for the measured QPS/TTFT curve: on
the RTX 5070 Ti Laptop with Qwen2.5-1.5B, TTFT P95 rose from 0.023 s at
concurrency 1 to 0.125 s at concurrency 32 while QPS reached 46.1.

### Diagnosis steps

1. `query_metrics('histogram_quantile(0.95, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))')`
   — confirm TTFT P95 is above the threshold.
2. `query_metrics('sum(vllm:num_requests_running)')` and
   `query_metrics('sum(vllm:num_requests_waiting)')` — determine whether requests
   are queued.
3. `query_metrics('max(vllm:kv_cache_usage_perc)')` — check whether KV cache is
   saturated (variant B) or the bottleneck is concurrency/throughput.
4. `search_runbook("TTFT degradation concurrency queueing num_requests_waiting vllm")`.

### Resolution

Reduce concurrency or add replicas. Use `calculate_capacity` with measured
QPS, tokens per request and per-replica throughput from the benchmark report;
include headroom. Proposed scaling needs human approval.

## Variant B: KV cache pressure

The GPU KV cache is exhausted (`vllm:kv_cache_usage_perc` close to 1), causing
preemption or admission delays. Waiting requests grow even if concurrency is not
unusually high; TTFT spikes. This is a memory/sequence-length problem, not just
a request-rate problem. Long **unique** prompts fill the cache; identical prompts
can share prefix-cache blocks and mask the pressure, so check whether the load
mix is varied and look at `vllm:prefix_cache_hits_total` / preemptions.

### Diagnosis steps

1. `query_metrics('max(vllm:kv_cache_usage_perc)')` — confirm near-saturation.
2. `query_metrics('sum(vllm:num_requests_waiting)')` and
   `query_metrics('sum(vllm:num_requests_running)')` — look for a build-up.
3. `query_metrics('sum(rate(vllm:num_preemptions_total[5m]))')` — preemptions
   rising with TTFT points to KV-cache pressure.
4. Check the request mix (long prompts / long generations, unique prompts that
   defeat prefix caching) and the configured `max_model_len` /
   `gpu_memory_utilization` for the vLLM deployment.
5. `search_runbook("TTFT degradation KV cache kv_cache_usage_perc preemption vllm")`.

### Resolution

Lower max concurrency / batch size, shorten prompts or outputs, increase GPU
memory allocation if the GPU has headroom, or add replicas. Changing vLLM flags
or scaling replicas requires approval; do not restart the inference server
without an approved plan.

## Evidence checklist

Cite the TTFT quantile value and at least one supporting metric (waiting
requests or KV-cache usage). If TTFT is normal and only end-to-end latency is
high, check generation length/TPOT instead; do not label it a TTFT incident.
