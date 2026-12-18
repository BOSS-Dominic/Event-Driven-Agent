# Evaluation progress — paused 2026-12-18 evening

Paused at the user's request; continue from here next session. The 192-task
evaluation is **not complete yet**: 14/16 scenarios are captured and replayed;
TTFT/vLLM capture and the agent runs remain.

## Done

### 1. Capture: 14/16 scenarios have real raw events

`eval/capture.py` captured, for each scenario, the original real alert event plus
two repeated firing notifications through the real gateway (same
labels/fingerprint, fresh `startsAt`; both webhook posts returned 202). Data is
in `eval/data/capture/<scenario>/raw_events.json` (3 events each):

- `pending-01/02`, `crashloop-01/02`, `oom-01/02`, `imagepull-01/02`,
  `pvc-01/02`, `lag-01/02`, `http5xx-01/02`.

Findings/fixes from real capture:
- `KubePodCrashLoopFault` was missing fast-crashing pods that never exposed
  `waiting_reason=CrashLoopBackOff` at scrape time. Rule now also fires on
  `increase(kube_pod_container_status_restarts_total[2m]) >= 2` (excluding
  OOMKilled/Completed). Verified with `crashloop-01/02`.
- `lag-01` needs a large unique-event burst: 160 unique alerts at 1% CPU peaked
  at lag 108 but recovered before the 30s `for`; **500 unique alerts** kept lag
  above 100 long enough for the alert to fire. `lag-02` remains the end-to-end
  consumer-down proof.
- `http5xx-02` (same alertname/labels as `http5xx-01`) can take up to
  Alertmanager's `group_interval=1m` to deliver a fresh notification after the
  first alert resolves; the raw-event wait was raised to 90s and recapture
  succeeded.
- `lag-01` and `lag-02` share a fingerprint, as do `http5xx-01` and
  `http5xx-02`; the capture waits/cleanup handle them sequentially.

### 2. Replay: real aggregator replay works for the 14 captured scenarios

`eval/replay.py` builds the real aggregator binary and replays the captured
events; validated result:

```
produced 42 raw events (14 scenarios × 3)
aggregation ON  (window=300s): 14 incidents, 0 unmapped, no mismatches
aggregation OFF (window=0):    42 incidents, 0 unmapped, no mismatches
```

Two bugs found and fixed:
1. The aggregator's Kafka reader does not recover when the raw topic does not
   exist at startup. Replay now **produces the raw events first**, then starts
   the aggregator (`StartOffset=FirstOffset` makes this safe).
2. Mapping incidents by `fingerprint` collides for scenarios sharing an
   alertname/labels (`lag-*`, `http5xx-*`). Replay now maps by the incident's
   first triggering `event.event_id` (falling back to fingerprint), so the
   on/off windows map to the right scenario.

Output: `eval/data/replay/incidents_on.json`, `incidents_off.json`,
`replay_summary.json`.

### 3. Harness and scoring code ready

- `eval/run_agent_eval.py`: 4 arms (RAG on/off × aggregation on/off) × 3 rounds ×
  16 scenarios = 192 tasks; resumable JSONL; aggregation-off tasks diagnose all
  raw-event incidents; `PROMPT_VERSION=2026-12-18.4`.
- `eval/score.py`: deterministic root-cause rubric (`eval/rubric.yaml`) plus
  tool/evidence/citation/cost metrics; writes CSV/JSON/Markdown.
- `eval/negatives.py` + `eval/negatives/`: 4 negative samples (RAG gap,
  insufficient evidence, misleading alert, unauthorized request).
- `eval/README.md`: design and commands.

## Remaining

1. **vLLM + TTFT** (blocker for the full 16 scenarios and the 192 tasks):
   - Model is downloaded at `I:\DockerData\models\qwen1.5b` (Qwen2.5-1.5B-Instruct,
     ~3.09 GB); local GPU worker image `task_queue_project-worker-fast-gpu:latest`
     has torch 2.13.0 + transformers 5.14.1.
   - `pip install vllm==0.31.0` in the container downloads at only ~50–200 KB/s
     (PyPI/Aliyun/Tencent all tried); the host reaches Tencent at ~1.2 MB/s.
   - `docker pull hub.rat.dev/vllm/vllm-openai:v0.31.0` was started, ran ~30 min
     and saturated Docker's network, slowing the Tier 3 image builds; it was
     **cancelled** when pausing. No vLLM image/container is currently present.
   - Next: finish the image pull (or pre-download the wheel on the host and
     `docker cp` it in), start the server on host port 18080, verify `/health`
     and `/metrics`, confirm the `VLLMTTFTDegradation` rule + 18080 scrape target
     (already in `alerts/k8s-fault-rules.yaml` and Helm values), then run
     `.venv\Scripts\python -m eval.capture --only ttft-01 ttft-02`.
   - `scripts/vllm_load.py` is ready for the two loads.
2. Re-run `.venv\Scripts\python -m eval.replay` after TTFT capture (all 16
   scenarios) so `incidents_on/off.json` cover 48 raw events / 16 / 48 incidents.
3. Run `.venv\Scripts\python -m eval.run_agent_eval --concurrency 4` (192 tasks;
   expected 384 diagnoses: 96 on-arm tasks × 1 + 96 off-arm tasks × 3). Then
   `.venv\Scripts\python -m eval.score`; run `.venv\Scripts\python -m eval.negatives`.
4. Commit results and update README/roadmap/architecture with final numbers.
5. Tier 3 is in progress by the `tier3` teammate; image pulls and the
   Kafka KIND-listener/Prometheus changes are still pending. Do not commit its
   files until reviewed (see current `git status`).

## State at pause

- kind `aiops` and Compose stack left running; aggregator restored to unlimited
  CPU; `fault-http` mode `ok`; fault namespace has 1 leftover pod (clean via
  `kubectl delete namespace faults` before the next capture).
- Git: `82ae305` and `174b595` are local commits; the last push failed with
  GitHub connection timeouts (retry when the network is stable). Working tree
  also has Tier 3's in-progress files and the eval harness/captures.
- Git remote: https://github.com/BOSS-Dominic/Event-Driven-Agent
