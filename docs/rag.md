# Runbook RAG (Day 4 + Tier 2: Qdrant, top-k tuning, RAGAS)

RAG is the agent's fourth tool, not a separate application. It runs inside the
Python FastMCP server (`search_runbook`); the other tools remain Prometheus/K8s
through the Go gRPC tool-service.

```
runbooks/ + reports/ + docs/architecture.md
        -> Markdown heading chunks -> local ONNX embeddings -> Chroma (default) | Qdrant (opt-in)
agent -> MCP search_runbook -> ranked chunks + citations (file#section)
```

Tier 2 changes (2026-12-19): an opt-in **Qdrant** backend selected with
`RAG_VECTOR_STORE=qdrant` (Chroma remains the default), **top-k tuning** over
3/5/8, and a **real RAGAS** answer-quality subset ([ragas.md](ragas.md)).
Evidence: [`eval/results/topk-2026-12-19.md`](../eval/results/topk-2026-12-19.md),
[`eval/results/ragas-2026-12-19/summary.md`](../eval/results/ragas-2026-12-19/summary.md).

## Corpus (real Markdown documents)

- `runbooks/kubernetes/`: pod pending, crashloop, OOMKilled, image pull, PVC
  pending, HTTP 5xx
- `runbooks/kafka/`: consumer lag and Kafka operations/replay
- `runbooks/vllm/`: TTFT degradation
- `runbooks/operations/`: capacity planning, incident triage and the six
  `platform-*.md` runbooks added by the Tier 2 platform-observability work
- `reports/vllm/`: real RTX 5070 Ti / Qwen2.5-1.5B benchmark report (from the
  same machine's `llm-serving-stack` project; provenance recorded in the file)
- `docs/architecture.md`: system architecture and semantics

The corpus is checked into the repository; the index is local and gitignored
(`.edap/`). On the stable snapshot used for the Tier 2 measurements
(2026-12-19 ~12:10Z, after the platform runbooks were final) `build_chunks`
reports **214 chunks from 19 sources**: kubernetes 50, operations 99, docs 34,
kafka 16, vllm 10, reports 5. (Day 4 reported 121 chunks; the corpus grew with
the platform runbooks and the updated `docs/architecture.md`.)

## Chunking

- Split by **Markdown heading**, not by a fixed character count; fenced code
  blocks are ignored so `# comments` in shell examples are not headings.
- Each chunk stores `source`, `title`, `section` (leaf heading), `section_path`,
  `category` and `chunk_index`.
- Sections longer than **800 characters** are split with **120 characters** of
  overlap, preferring paragraph/newline/sentence/space boundaries.
- The embedding input is `title — section_path` + chunk body; the stored text
  remains the chunk body for citations.
- Chunk IDs are deterministic (sha1 of source, section path, index and text).

## Embedding and vector stores

- Default embedding: Chroma's bundled **ONNX all-MiniLM-L6-v2** (384-dim, CPU,
  no API key). It is computed by `edap.rag.embeddings`, so both backends receive
  identical vectors and cosine scores.
- **Chroma (default)**: persistent collection `edap_runbooks` at
  `.edap/rag/chroma` (cosine space). Unchanged from Day 4; all existing Chroma
  tests still pass.
- **Qdrant (opt-in, Tier 2)**: `RAG_VECTOR_STORE=qdrant`; a Qdrant HTTP backend
  in `python/src/edap/rag/qdrant_store.py` using `qdrant-client==1.15.1` against
  Qdrant `v1.15.5` (Compose service `qdrant`, host ports 6333/6334, volume
  `qdrant-data`). The implementation:
  - stores the deterministic `chunk_id` in the point payload and derives a
    stable UUIDv5 point id from it (Qdrant ids must be UUID/int);
  - creates the collection lazily with `size=384, distance=Cosine` from the
    first embedded batch;
  - supports the same `count/index/search(category=...)/reset` interface as
    Chroma; `SearchResult.score` is the Qdrant COSINE score (equal to Chroma's
    `1 - distance`);
  - is imported lazily so a Chroma-only install never imports `qdrant-client`;
  - accepts `RAG_QDRANT_PATH` for qdrant-client's embedded local mode (no
    server); used by the offline unit tests, not by the Compose setup.

### Qdrant configuration

| Variable | Default | Purpose |
|---|---|---|
| `RAG_VECTOR_STORE` | `chroma` | `chroma` (default) or `qdrant` |
| `RAG_QDRANT_URL` | `http://127.0.0.1:6333` | Qdrant REST endpoint |
| `RAG_QDRANT_API_KEY` | empty | optional API key (local Compose has none) |
| `RAG_QDRANT_PATH` | empty | optional embedded local-mode storage dir |
| `RAG_QDRANT_TIMEOUT` | `10` | client timeout (seconds) |
| `RAG_PERSIST_DIR` | `.edap/rag/chroma` | artifacts dir; with the qdrant backend the legacy chroma default is redirected to `.edap/rag/qdrant` so Qdrant never overwrites Chroma's `manifest.json`/`chunks.jsonl` |
| `RAG_COLLECTION` | `edap_runbooks` | collection name (both backends) |

### Activating Qdrant (Chroma stays the default)

```powershell
# 1) start Qdrant (only this service; the rest of the stack is untouched)
docker compose -f deploy/compose.yml up -d qdrant
curl.exe -s http://127.0.0.1:6333/readyz        # -> all shards are ready

# 2) build the same corpus into Qdrant (collection edap_runbooks, artifacts .edap/rag/qdrant)
./scripts/qdrant-ingest.ps1

# 3) point the Python RAG at Qdrant and restart the FastMCP server
#    .env: RAG_VECTOR_STORE=qdrant   (RAG_PERSIST_DIR may stay at the legacy chroma default)
#    then restart the MCP server process; verify search_runbook citations.
```

Reasons to keep the switch in `.env`: `load_env()` uses `override=False`, so
process environment variables win; the running `:18065` MCP server is **still on
Chroma** (it was not restarted as part of this work). Rollback is simply
`RAG_VECTOR_STORE=chroma`; the Chroma index is never modified by Qdrant runs.
`RAG_AUTO_INGEST=true` lets the MCP server build an empty Qdrant collection on
first search; prebuilding with `qdrant-ingest.ps1` makes demo timing predictable.

**Image pull note (2026-12-19).** Docker Hub (`registry-1.docker.io`) stalled
through the Docker Desktop proxy, as documented in
[tier3.md](tier3.md#environment-findings-and-workarounds-updated-2026-12-19).
`docker pull docker.1ms.run/qdrant/qdrant:v1.15.5` succeeded from the
`docker.1ms.run` mirror (digest
`sha256:0fb8897412abc81d1c0430a899b9a81eb8328aa634e7242d1bc804c1fe8fe863`,
259 MB) and was retagged `qdrant/qdrant:v1.15.5`, which is what
`deploy/compose.yml` references. Log: `logs/qdrant-pull-1ms.log`. If the image
is missing on another machine, use the same mirror command (or
`docker.xuanyuan.me` / `hub.rat.dev`, which answered during the probe) before
`compose up`. `docker.1ms.run` and `docker.m.daocloud.io` returned HTTP 401 on
`/v2/` (normal auth challenge); `mirror.gcr.io` and direct Docker Hub timed out.

## Retrieval tool

`search_runbook(query, top_k=5, category=None)` returns:

```json
{
  "query": "Pod Pending Insufficient cpu FailedScheduling",
  "top_k": 5,
  "category": null,
  "count": 5,
  "results": [
    {
      "chunk_id": "...",
      "source": "runbooks/kubernetes/pod-pending.md",
      "section": "Variant A: Insufficient CPU",
      "section_path": "Pod Pending Runbook > Variant A: Insufficient CPU",
      "category": "kubernetes",
      "text": "...",
      "score": 0.82,
      "citation": "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU"
    }
  ]
}
```

`category` filters the corpus (`kubernetes | kafka | vllm | operations | reports
| docs`). `top_k` is clamped to 1–10 (the tool) / 1–20 (the stores).
`search_runbook` is in the agent's default tool allowlist; the finalize prompt
requires citations with `source#section`, and the agent must say when no
relevant runbook was retrieved. The default `top_k` stays **5** (see tuning
below).

## Verification (2026-12-19)

### Tests

Commands (project venv `.venv`, Python 3.10.11; caches/temp on `I:\...\logs`):

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# unit/offline (includes the new qdrant-client embedded-mode tests)
.venv\Scripts\python.exe -m pytest python\tests -q
# + live Chroma and live Qdrant retrieval suites (Qdrant:6333 required)
$env:EDAP_RUN_RAG_INTEGRATION='1'; $env:EDAP_RUN_QDRANT_INTEGRATION='1'
.venv\Scripts\python.exe -m pytest python\tests -q
```

| Run | Result |
|---|---|
| unit/offline (`pytest python/tests -q`) | **33 passed, 44 skipped** (skips are the env-gated live suites) |
| unit/offline + Chroma live + Qdrant live | **73 passed, 4 skipped** in 54.07s (the 4 skips are `test_mcp_integration.py`, gated by `EDAP_RUN_INTEGRATION=1`) |
| `test_mcp_integration.py` with `EDAP_RUN_INTEGRATION=1` | **3 passed, 1 failed** — tools list, `search_runbook`, `calculate_capacity` pass; `test_mcp_query_metrics_reads_real_cluster` fails because the live `faults` namespace no longer has a Pending pod (E2 faults were cleaned up). Unrelated to RAG. |

New tests: `python/tests/test_rag_qdrant.py` (9 tests: point-id UUIDs,
index/count/search, idempotent re-index, category filter, reset, blank query,
`create_store` selection/unknown backend, Chroma default, artifact redirect) and
`python/tests/test_rag_qdrant_integration.py` (20 tests over the real corpus and
live Qdrant: 17 symptom queries, category filter, citation shape, manifest).
The 3 chunking tests and 20 Chroma retrieval tests still pass.

### Qdrant retrieval parity

`eval/ragas/run_topk_parity.py` builds **fresh indexes of the same 214-chunk
corpus snapshot** into Chroma (`logs/rag-eval/chroma`) and Qdrant
(`edap_runbooks_eval` on `http://127.0.0.1:6333`, artifacts
`logs/rag-eval/qdrant`), then queries both with the 33-query set
(`eval/ragas/queries_topk.json`: the 17 RAG integration-test queries + one real
`search_runbook` query per E2 scenario, with expected runbook and cited sections).

| Parity check at top-5 | Result |
|---|---|
| Top-1 citation identical | **33/33 (100%)** |
| Full top-5 citation list identical (including order) | **33/33 (100%)** |
| Mean top-5 citation-set Jaccard / min | **1.0000 / 1.0000** |
| Expected runbook hit agreement / rank equal | **33/33 / 33/33** |
| Citation-qrel hit agreement / rank equal (16 agent queries) | **16/16 / 16/16** |
| Top-1 score absolute difference (4-decimal cosine scores) | **0.0 mean / 0.0 max** |
| Shared-citation score absolute difference | **0.0 mean** |
| Category filter (`vllm kv cache`, category=`vllm`, top 3) | identical citations and categories |
| `edap_runbooks` activation collection | 214 points, 384-dim, Cosine, status green; artifacts `.edap/rag/qdrant/manifest.json` (`backend: qdrant`) |

The 17 test queries have file-level qrels only, so the citation-qrel row covers
the 16 agent queries. The only non-rank-1 expected file is `test-17` ("vLLM
benchmark concurrency QPS TTFT 46 QPS" → `reports/vllm/...` at rank 3), which is
why source MRR is 0.980 rather than 1.000.

### Top-k tuning (3 / 5 / 8)

3, 5 and 8 chunks per query; 3 timed repeats per (query, k) after a per-store
warm-up (33 queries × 3 k × 3 repeats = 297 timed `search()` calls per backend;
metrics come from the final repeat). Full tables:
[`eval/results/topk-2026-12-19.md`](../eval/results/topk-2026-12-19.md).

| Backend | top_k | source hit@k | source MRR | agent citation hit@k | citation MRR | latency mean / p95 |
|---|---|---|---|---|---|---|
| Chroma | 3 | 1.000 | 0.980 | 0.938 (15/16) | 0.771 | 465.6 / 555.9 ms |
| Chroma | 5 | 1.000 | 0.980 | **1.000 (16/16)** | 0.786 | 468.7 / 562.7 ms |
| Chroma | 8 | 1.000 | 0.980 | 1.000 | 0.786 | 476.1 / 578.4 ms |
| Qdrant | 3 | 1.000 | 0.980 | 0.938 (15/16) | 0.771 | 509.6 / 577.5 ms |
| Qdrant | 5 | 1.000 | 0.980 | **1.000 (16/16)** | 0.786 | 516.0 / 588.1 ms |
| Qdrant | 8 | 1.000 | 0.980 | 1.000 | 0.786 | 519.0 / 590.5 ms |

Latency is dominated by the CPU ONNX query embedding (~450 ms on this host);
profiling showed Chroma's collection query ~2 ms and Qdrant's count+query
~20–35 ms. **Recommendation: keep the default `top_k=5`.** k=3 loses one cited
section (`agent-imagepull-01`: its cited sections appear at rank 4); k=5 reaches
100% citation hit; k=8 adds no hit or MRR gain while adding prompt tokens. The
backend choice is a wash on quality; Qdrant costs ~40–50 ms extra per search.

### MCP path with Qdrant

To prove the FastMCP tool itself works on Qdrant without touching the live
server, a second FastMCP instance was started on `:18067` with
`RAG_VECTOR_STORE=qdrant`, `RAG_QDRANT_URL=http://127.0.0.1:6333`,
`RAG_COLLECTION=edap_runbooks`, `RAG_AUTO_INGEST=false` and stopped after the
check. It exposed the same six tools and `search_runbook` returned the same
top-3 citations as the live Chroma `:18065` server for Pod Pending,
CrashLoopBackOff dependency and vLLM KV-cache queries
(`logs/mcp-qdrant-verify.log`). `:18065` was **not** switched to Qdrant; it
remains on Chroma (its index is the pre-existing 131-chunk build from 10:14;
the 214-chunk evaluations read the corpus directly, not that index).

### RAGAS answer-quality subset

See [ragas.md](ragas.md): real `ragas==0.4.4` metrics (faithfulness, answer
relevancy, context precision/recall) on 12 RAG-on E2 answers with DeepSeek
`deepseek-chat` as judge. Saved runs: mean faithfulness 0.83, answer relevancy
0.67, context precision 0.73/0.67 (two runs), context recall 0.92.
This is real RAGAS, not a fallback.

## Operational notes

- **Telemetry hang:** RAGAS posts anonymous usage events to
  `t.explodinggradients.com` from inside `agenerate()`; on this network the POST
  hung (process stuck, py-spy stack in `ragas/_analytics.py`). Both the runner
  and `scripts/ragas-subset.ps1` set `RAGAS_DO_NOT_TRACK=true`; keep it set.
- **Do not kill by wildcard:** when stopping an extra MCP instance, stop only its
  own PID/child. A broad `CommandLine -like '*edap.mcp_server*'` filter matched
  and terminated the live `:18065` launcher once during this work; it was
  restarted immediately (verified with `search_runbook`) and remains on Chroma.
- **`RAG_TOP_K`** is documented in `.env.example`/Helm, but `search_runbook`
  uses the fixed default 5 (and the agent's tool calls pass 5); the tuning above
  confirms 5 is the right value. Wiring the env var is deliberately left as a
  follow-up instead of changing the verified tool contract.

## Remaining gaps

- FastMCP `:18065` remains on Chroma by default; switching it to Qdrant is an
  operator `.env` change + restart (not done here to avoid disturbing the live
  agent/eval stack). Qdrant was verified through a second FastMCP instance and
  the shared `RunbookRAG` service path.
- Qdrant image is pinned by tag, not by digest; no auth/TLS or payload index on
  `category` (fine for 214 points, full scan; add `create_payload_index` before
  scaling the corpus).
- Parity/top-k use 33 queries (17 test + 16 E2 agent queries); the running
  Chroma index (131 chunks) predates the 214-chunk snapshot and was not rebuilt.
- RAGAS covers 12 of 96 RAG-on tasks, one judge model, one reference sentence
  per scenario and reconstructed (not raw top-k) contexts; see the limitations
  in [ragas.md](ragas.md).
- The 4 `test_mcp_integration.py` tests need `EDAP_RUN_INTEGRATION=1` and a live
  fault; one currently fails for lack of a Pending pod (environment, not RAG).

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'

# Qdrant backend (start service + build activation index; Chroma untouched)
docker compose -f deploy/compose.yml up -d qdrant
./scripts/qdrant-ingest.ps1

# parity + top-k (builds fresh Chroma & Qdrant indexes from the corpus; ~5 min)
./scripts/qdrant-rag-eval.ps1

# RAGAS subset (isolated venv logs/ragas-venv; real ragas + DeepSeek judge)
./scripts/ragas-subset.ps1              # add -Bootstrap to create the venv
./scripts/ragas-subset.ps1 -Tag 2026-12-19-r2   # replicate run
```
