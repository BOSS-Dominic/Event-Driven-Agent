# vLLM serving and TTFT faults (real, live 2026-12-19)

Status: **vLLM v0.31.0 is serving Qwen2.5-1.5B-Instruct on host port 18080**,
scraped by Prometheus, and the real `VLLMTTFTDegradation` rule fires on real
load. `ttft-01` (concurrency queueing) is captured by the live evaluation;
`ttft-02` (long-context / KV-cache pressure) was made reproducible with unique
long prompts (see below). No mock metrics are used.

## Runtime

| Item | Value |
|---|---|
| GPU | NVIDIA GeForce RTX 5070 Ti Laptop GPU, 12,227 MiB |
| Model | `/models/qwen1.5b` = Qwen2.5-1.5B-Instruct (3.09 GB on `I:\DockerData\models`) |
| Image | `edap-vllm:0.31.0` (25.2 GB): `task_queue_project-worker-fast-gpu:latest` + `pip install vllm==0.31.0` |
| Host port | `18080 -> 8000` |
| Prometheus target | `host.docker.internal:18080` in the `edap-go-services` job (`up == 1`) |
| KV cache | 1.41 GiB, 52,672 tokens, max concurrency 25.72x at 2048 tokens/request |

Why pip in the worker image: the official `vllm/vllm-openai:v0.31.0` image is
9.04 GB compressed (40 layers). Docker pulls through the available mirror were
~0.25 MB/s and had to be abandoned; the host reached the Tencent PyPI mirror at
~4 MB/s, so vLLM was installed inside the existing CUDA worker image (which
already had torch 2.13.0, transformers 5.14.1, tokenizers, triton). The
resulting container was committed to `edap-vllm:0.31.0` so it can be restarted
without reinstalling.

Start (image already has vLLM; do not use `--disable-log-stats`):

```powershell
docker run -d --name edap-vllm --gpus all --ipc=host --shm-size=16g `
  -p 18080:8000 -v 'I:\DockerData\models:/models' `
  -e VLLM_USE_FLASHINFER_SAMPLER=0 -e VLLM_LOGGING_LEVEL=INFO `
  --entrypoint bash edap-vllm:0.31.0 -lc "exec python3 -m vllm.entrypoints.openai.api_server `
    --model /models/qwen1.5b --served-model-name qwen-1.5b --host 0.0.0.0 --port 8000 `
    --gpu-memory-utilization 0.4 --max-model-len 2048 --max-num-seqs 32 `
    --no-enable-log-requests --enable-per-request-metrics"
```

Startup takes ~3-4 min on the first boot (model load + torch.compile + CUDA graph
capture); the committed image caches the compile artifacts.

## Metrics (observed on `/metrics`)

`vllm:time_to_first_token_seconds_bucket{model_name,le}`, `vllm:e2e_request_latency_seconds_bucket`,
`vllm:num_requests_running`, `vllm:num_requests_waiting`,
`vllm:num_requests_waiting_by_reason{reason="capacity|deferred"}`,
`vllm:kv_cache_usage_perc`, `vllm:num_preemptions_total`,
`vllm:prompt_tokens_total`, `vllm:generation_tokens_total`,
`vllm:request_success_total`, `vllm:prefix_cache_hits_total`, etc.

Two gotchas found the hard way:
1. `--disable-log-stats` **disables vLLM engine stats and Prometheus metrics** on
   v0.31: `/metrics` then exposes only Python/process metrics (~73 lines) and no
   `vllm:*` series. Leave it off; use `--enable-per-request-metrics`.
2. The KV-cache gauge is `vllm:kv_cache_usage_perc` (v0.31); the older
   `vllm:gpu_cache_usage_perc` is not emitted. The runbook, scenario keywords and
   Grafana board were updated accordingly.

## Alert rule and probes

`VLLMTTFTDegradation` (in `alerts/k8s-fault-rules.yaml`):
`histogram_quantile(0.95, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[1m]))) > 0.25`
for 15s.

| Probe | Load | Observed |
|---|---|---|
| baseline | concurrency 4, 300-char prompts, 32 max tokens, 20s | 274 req, 13.56 req/s, latency P95 0.297s, **TTFT P95 0.039s**, alert inactive |
| concurrency queueing (`ttft-01`) | concurrency 64, 300-char prompts, 128 max tokens | 869 req in 35s, 23.15 req/s, latency P95 2.97s, **TTFT P95 2.42s**, running 32 / waiting 32 (`reason=capacity`), KV usage low -> alert **firing** at 10:02:56Z |
| KV-cache pressure (`ttft-02`) | concurrency 48, **8000-char unique prompts**, 256 max tokens | 227 req in 47s, 4.8 req/s, latency P95 12.8s, **TTFT P95 7.28s**, running 32 / waiting 16 (`capacity`), **KV usage 91.2%** -> alert **firing** |

Prefix caching matters: with identical prompts the workers share prefix blocks
(hit rate ~82%) and KV usage stayed at ~7% even with "long" prompts; the
`--unique-prompts` flag puts a unique nonce at the start of every request, which
defeats prefix sharing and produces real KV-cache pressure. The probe evidence
is in `logs/eval-ttft-*.log` and `logs/kv-probe3.log` (gitignored).

## Fault captures

- `ttft-01`: `--concurrency 64 --prompt-chars 300 --max-tokens 128`; alert fires
  with TTFT P95 ~2.4s; 3 raw events captured and replayed live (1 incident with
  aggregation on, 3 with aggregation off) while the load remains active.
- `ttft-02`: `--concurrency 48 --prompt-chars 8000 --max-tokens 256 --unique-prompts`;
  alert fires with TTFT P95 ~7s and KV cache ~91%; same capture/eval flow.
- Both use `VLLMTTFTDegradation`; Alertmanager grouping can delay a second
  notification of the same alert class by up to `group_interval=1m`, so capture
  waits up to 90s for the raw event.

Runbook: `runbooks/vllm/ttft-degradation.md`. Board: `edap-vllm-serving`
(`deploy/grafana/dashboards/edap-vllm-serving.json`), now live-wired.
Evaluation: see `docs/eval-results.md` (TTFT rows) and `eval/README.md`.
