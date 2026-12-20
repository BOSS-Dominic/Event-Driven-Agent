# Runbook RAG — productionized (live index sync, hybrid retrieval, cache, citation validation, trace)

RAG is the agent's fourth tool, not a separate application. It runs inside the
Python FastMCP server (`search_runbook`); the other tools remain
Prometheus/K8s through the Go gRPC tool-service.

```
runbooks/ + reports/ + docs/architecture.md
        -> Markdown heading chunks -> local ONNX embeddings -> Chroma (default) | Qdrant (opt-in)
        -> optional BM25 + dense RRF fusion (RAG_HYBRID) -> top-k + citations (file#section)
        -> citation validation + evidence gate + raw retrieval trace
agent -> MCP search_runbook / validate_runbook_citations -> citations
```

Task-10 (2026-12-20) changes, all verified on the live stack:

| Area | Result | Evidence |
|---|---|---|
| Live index sync | live MCP `:18065` was synced **131 → 217** chunks at 13:54Z, and after the corpus grew again to **287 chunks / 22 sources** (3 new operations runbooks) the stale detector flagged it and it was rebuilt **217 → 287** at 15:00Z; backups kept, one-command rollback | [live sync](#live-index-sync-and-operations), `scripts/reindex_rag.ps1` |
| Hybrid retrieval | BM25 + dense RRF implemented and evaluated on 33+6 queries; **ties dense on hit/MRR, so dense stays the default**; `RAG_HYBRID=true` opts in | [`retrieval-hybrid-2026-12-20.md`](../eval/results/retrieval-hybrid-2026-12-20.md) |
| Query latency | LRU query-embedding cache + ONNX thread tuning: **~507 ms → ~21 ms cold / ~1.8 ms warm** (Chroma, quiet run); **~18 ms at 12 threads vs ~478 ms ORT default** embedding-only | [`retrieval-cache-2026-12-20.md`](../eval/results/retrieval-cache-2026-12-20.md) |
| Citation validation + gate | real `file#section` resolver against corpus headings + evidence-quote overlap; `validate_runbook_citations` MCP tool; `evidence_gate` + `apply_evidence_policy`; search response exposes `citations_valid`/`validation`/`evidence_gate` | `python/src/edap/rag/validation.py`, 44 new unit tests |
| Retrieval trace | raw top-k JSONL trace per `search_runbook` call with incident/action ids, rotation, no secrets | `logs/retrieval/retrieval-trace.jsonl`, `edap.rag.trace` |
| RAGAS expansion | real `ragas==0.4.4` on **24** RAG-on E2 answers (12 baseline + 12 expansion), two runs vs n=12 | [ragas.md](ragas.md), [`comparison-vs-n12.md`](../eval/results/ragas-2026-12-20/comparison-vs-n12.md) |

> **Corpus drift (214 → 217 → 287) — three snapshots matter.**
>
> | Snapshot | Chunks / sources | What changed | Used by |
> |---|---|---|---|
> | 214 | 214 / 19 | 2026-12-19 ~12:10Z Tier 2 snapshot | prior n=12 RAGAS, top-k 2026-12-19, parity 2026-12-19 |
> | **217** | 217 / 19 | `docs/architecture.md` updated at 12:57Z (OTel commit `0e8cbb5`): +7 / −4 chunks in `Tier 2 additions` / `Next steps` | rebuilt live index 13:54Z; **top-k/parity 2026-12-20, hybrid 2026-12-20, cache bench, RAGAS n=24** |
> | **287** | 287 / 22 | 3 new `runbooks/operations/` files at 14:55–14:56Z (`slo-runbook.md`, `paging.md`, `paging-drill.md`): +70 operations chunks | **final live Chroma + Qdrant index (15:00–15:01Z)** |
>
> **291 (2026-12-20 — final live)**: `docs/architecture.md` edits on 12/20
> changed the corpus content; after a final reindex both Chroma and Qdrant are at
> **291 chunks/22 sources with the same digest `392eb7cd…`** (backup
> `chroma-291chunks-20261220T101342Z`; live `stale=false`, live=corpus=291).
> The earlier 09:11Z reindex was 291 chunks but with a pre-edit digest; the
> 10:13Z Qdrant re-ingest + 10:14Z Chroma reindex closed that drift. Measured
> snapshot remains 217; see `logs/reindex-rag-20261220-final.log`.
>
> The stale-index detector caught the 217→287 drift live at ~14:59Z
> (`rag_index_status`: `status=stale`, `live_count=217`, `corpus_chunks=287`), and
> the live index was rebuilt to 287 before closing. The hybrid/top-k/cache/RAGAS
> measurements were taken on the 217 snapshot; the 3 new runbooks are operations
> docs that no E2 answer cites, so RAGAS contexts/answers are unaffected. The
> archived 214-chunk artifacts remain in `eval/results/` (and the E2 answers are
> unchanged in all cases). See [ragas.md](ragas.md) for the RAGAS implication.

## Corpus and chunking

- `runbooks/kubernetes/`: pod pending, crashloop, OOMKilled, image pull, PVC
  pending, HTTP 5xx
- `runbooks/kafka/`: consumer lag and Kafka operations/replay
- `runbooks/vllm/`: TTFT degradation
- `runbooks/operations/`: capacity planning, incident triage, the six
  `platform-*.md` runbooks (agent/executor consumer down, aggregator DLQ growth,
  aggregator retry errors, aggregator stalled, gateway webhook 5xx, lag exporter
  down) and the 3 SLO/paging runbooks added at 14:55–14:56Z (`slo-runbook.md`,
  `paging.md`, `paging-drill.md`)
- `reports/vllm/`: real RTX 5070 Ti / Qwen2.5-1.5B benchmark report
- `docs/architecture.md`: system architecture and semantics

`build_chunks` on the **final live snapshot (15:00Z): 287 chunks from 22
sources** — kubernetes 50, operations 169, kafka 16, vllm 10, reports 5, docs
37. The 217-chunk snapshot (operations 99, 19 sources) was what the 2026-12-20
retrieval/RAGAS evaluations measured; the 214-chunk snapshot was the 2026-12-19
Tier 2 baseline.

Chunking is unchanged from Day 4: split by Markdown heading (fenced code blocks
ignored), 800-char max sections with 120-char overlap preferring
paragraph/newline/sentence boundaries, embedding input `title — section_path` +
body, deterministic sha1 chunk ids, `chunk_index` for duplicate leaf headings.
Each chunk keeps `source`, `title`, `section` (leaf heading), `section_path`
(full heading path), `category` so citations point at `file#section`.

## Embedding, ONNX threads and the query cache

- Default embedding: Chroma's bundled **ONNX all-MiniLM-L6-v2** (384-dim, CPU,
  no API key), computed by `edap.rag.embeddings` so both vector stores receive
  identical vectors and cosine scores.
- **ONNX thread control (new).** Chroma's default ONNX session lets ONNX
  Runtime pick the thread count; on this 24-logical-CPU host that is 24 threads,
  which oversubscribes and is ~26x slower for single-query MiniLM inference.
  `RAG_EMBED_THREADS` overrides the intra-op thread count (inter-op is set to 1):
  unset/`auto` = `clamp(logical_cpus // 2, 2, 12)` = **12 on this host**; `0` =
  ONNX Runtime default. Quiet-host embedding sweep (33 queries, `embed_query`
  only, cache disabled):
  - ORT default **478 ms** mean / 545 ms p95; 2 threads 79 ms; 4 threads 42 ms;
    6 threads 30 ms; 8 threads 23 ms; **12 threads 18 ms**; 16 threads 27 ms;
    24 threads 125 ms.
- **LRU query-embedding cache (new).** In-process `OrderedDict` LRU keyed by
  the stripped query text; default enabled, maxsize 256
  (`RAG_EMBED_CACHE`, `RAG_EMBED_CACHE_SIZE`). Only query embeddings are cached
  (document ingestion always embeds fresh); the cache is per process and starts
  cold after a restart. Repeated identical symptom queries hit; the first query
  for new text pays the cold embedding cost.
- Correctness: the cache stores the same vectors; the model and vectors are
  identical with or without thread tuning (FP reduction order may differ in the
  last bits, but top-1 citations/scores on the 33-query set are unchanged:
  hit@5 1.000, MRR 0.980, top-1 scores identical to 4 decimals across the
  Chroma/Qdrant parity run).

### Vector stores

- **Chroma (default)**: persistent collection `edap_runbooks` at
  `.edap/rag/chroma` (cosine space). Artifacts: `manifest.json`,
  `chunks.jsonl`, `chroma.sqlite3`.
- **Qdrant (opt-in, Tier 2)**: `RAG_VECTOR_STORE=qdrant`; HTTP backend
  (`qdrant-client==1.15.1` against Qdrant `v1.15.5`, Compose service `qdrant`,
  ports 6333/6334) with deterministic UUIDv5 point ids derived from the chunk
  id, cosine scores and lazy import. `RAG_QDRANT_PATH` enables embedded local
  mode for offline tests. The activation index (`.edap/rag/qdrant`) was rebuilt
  with the corpus at each sync: **217 points** at 14:24Z (`chunk_ids_sha256`
  `b5df68a0…`, matching Chroma's 217 index) and **287 points** at 15:01Z
  (`chunk_ids_sha256` `9f2eff66…`, matching Chroma's 287 index; verified
  `points_count=287` on Qdrant). Evaluation collections are deleted after each
  eval.
- Manifests now carry `chunk_ids_sha256` (SHA256 over sorted chunk ids; ids hash
  source+heading+text), `retrieval` (`dense`/`hybrid`) and `hybrid` config.

## Hybrid retrieval (BM25 + dense fusion) — opt-in, dense default

`python/src/edap/rag/hybrid.py` adds a pure-Python Okapi BM25 index over the
persisted `chunks.jsonl` (heading-enriched text, lowercased alphanumeric
tokens, stopword list, identifiers kept whole: `PlatformAggregatorDLQGrowth`,
`edap_consumer_lag`, `5xx`) and fuses it with dense results:

- `HybridVectorStore` wraps a dense `VectorStore`; `create_store(..., hybrid=True)`
  or `RAG_HYBRID=true` wraps it. Default (`RAG_HYBRID` unset/false) is the plain
  dense store — response contract unchanged.
- Fusion: **RRF** (default; `score = Σ weight / (k + rank)`, `k=60`,
  dense/BM25 weights 1.0/1.0) or **weighted** (`w_d·cosine + w_b·BM25/max`).
  `RAG_HYBRID_FUSION=rrf|weighted`, `RAG_HYBRID_RRF_K`,
  `RAG_HYBRID_DENSE_WEIGHT`, `RAG_HYBRID_BM25_WEIGHT`, `RAG_HYBRID_POOL=20`.
- With hybrid on, `SearchResult.score` is the fused score and
  `dense_score`/`bm25_score`/`dense_rank`/`bm25_rank` are added to results
  (and to `to_dict()`); the gate uses `dense_score`, never the fused score.
- Dense fallback is automatic and never fails a search: if `chunks.jsonl` is
  missing/stale (count or manifest digest mismatch) or BM25 has no matching
  term, the wrapper logs once and returns the dense results with
  `last_meta.mode="dense-fallback"`; `retrieval.mode` in the MCP response says
  so. `reset()`/`index()` invalidate the BM25 cache.
- A unit test demonstrates the main hybrid benefit: a chunk matched only
  lexically is recovered even when the dense top-k misses it (`dense_score=None`,
  `bm25_rank=1`).

### Evaluation: 33 queries + 6 extra, Chroma and Qdrant

`eval/ragas/run_hybrid_eval.py` builds fresh 217-chunk indexes into Chroma and
Qdrant, then runs dense, hybrid RRF (1.0/1.0), hybrid RRF (BM25 weight 0.5) and
hybrid weighted (1.0/1.0). 33 queries are the standard set (`17 test + 16 E2
agent`, `eval/ragas/queries_topk.json`); 6 extra queries cover the platform
runbooks that postdate the 33-query set. Each mode: warm-up (excluded) → cold
pass (first time each query is seen, cache miss) → 3 warm repeats (cache hit).
Full tables and per-query details: [`retrieval-hybrid-2026-12-20.md`](../eval/results/retrieval-hybrid-2026-12-20.md).

| Backend | Mode | source hit@5 | source MRR | agent citation hit@5 | citation MRR | cold mean / p95 ms | warm mean / p95 ms |
|---|---|---|---|---|---|---|---|
| Chroma | dense | 1.000 | 0.983 | 1.000 | 0.786 | 20.4 / 25.8 | 1.9 / 2.2 |
| Chroma | hybrid RRF | 1.000 | 0.983 | 1.000 | 0.786 | 22.1 / 28.1 | 3.2 / 3.4 |
| Chroma | hybrid RRF (BM25 0.5) | 1.000 | 0.983 | 1.000 | **0.755** | 22.7 / 28.9 | 3.2 / 3.5 |
| Chroma | hybrid weighted | 1.000 | 0.983 | 1.000 | **0.714** | 23.2 / 29.4 | 3.4 / 3.8 |
| Qdrant | dense | 1.000 | 0.983 | 1.000 | 0.786 | 48.6 / 84.7 | 39.3 / 65.1 |
| Qdrant | hybrid RRF | 1.000 | 0.983 | 1.000 | 0.786 | 81.8 / 117.9 | 61.1 / 82.2 |
| Qdrant | hybrid RRF (BM25 0.5) | 1.000 | 0.983 | 1.000 | **0.755** | 82.6 / 126.2 | 59.3 / 85.1 |
| Qdrant | hybrid weighted | 1.000 | 0.983 | 1.000 | **0.714** | 83.6 / 126.9 | 55.1 / 82.7 |

- All 39 queries hit the expected runbook in the top 5 in every mode; the 6
  extra platform queries are all rank 1 (`extra` subset: hit 1.000, MRR 1.000
  for dense and RRF).
- **Hybrid RRF ties dense** on every quality metric (same hit@5, source MRR
  0.983, citation hit 1.000, citation MRR 0.786). It reorders 9 of 39 top-1
  citations inside the same expected file (e.g. `pending-01`: `Variant A:
  Insufficient CPU` → `Diagnosis steps`; `platform-retry`: `Evidence to
  capture` → `Diagnosis`), gains 0 and loses 0 expected citations; citation
  ranks improve 2 and worsen 2. BM25 weight 0.5 and weighted fusion **hurt**
  citation MRR (0.755 / 0.714 vs 0.786).
- Latency: warm Chroma 1.9 ms dense vs 3.2 ms RRF (+1.3 ms, BM25 + fusion);
  Qdrant 39.3 vs 61.1 ms (+22 ms, dense pool 20 + BM25). Cold adds one
  embedding miss (~18 ms) on Chroma.
- **Decision: keep dense as the default.** Hybrid gives no hit/MRR gain on the
  33-query set, adds latency, and reorders top-1 (which is what the agent reads
  first), so `RAG_HYBRID` stays off (`RAG_HYBRID=false`). It is implemented,
  tested and documented as an opt-in for corpora/queries where exact rare
  tokens matter (`RAG_HYBRID=true`), with safe dense fallback.

## Retrieval tool and response contract

`search_runbook(query, top_k=5, category=None, incident_id=None, action_id=None)`
keeps the original fields (`query`, `top_k`, `category`, `count`, `results[]`
with `chunk_id/source/title/section/section_path/category/text/score/citation`)
and adds (task-10, backward compatible):

| Field | Meaning |
|---|---|
| `retrieval.backend` / `retrieval.mode` | `chroma|qdrant`; `dense|hybrid|dense-fallback` |
| `retrieval.fusion` / `hybrid` | `rrf|weighted|null`; hybrid active |
| `retrieval.elapsed_ms` / `dense_top_score` | retrieval call time; best dense cosine in the candidate pool (gate input) |
| `retrieval.trace_id` / `trace_persisted` | id of the persisted raw top-k trace record |
| `citations_valid` / `citations_supported` | all returned citations resolve to real corpus headings / also pass quote checks (no quotes here) |
| `validation` | `{checked, valid, supported, all_valid, all_supported, invalid:[{citation,reason}]}` |
| `evidence_gate` | `{status: ok|insufficient_evidence, allow, action: allow|force_insufficient_evidence, reason, top_score, min_score, results, query}` |

Under hybrid retrieval each result additionally has `dense_score`, `bm25_score`,
`dense_rank`, `bm25_rank`; under dense default the result schema is unchanged.
The agent prompt (owned by memory) was updated to respect validation/gate
fields and to call `validate_runbook_citations` when available.

New read-only MCP tools (in addition to the original six; `test_mcp_integration`
uses a subset check):

- **`validate_runbook_citations(citations: list[str], quotes: list[str] | None = None, min_quote_overlap: float = 0.5)`**
  → `{checked, valid, supported, all_valid, all_supported, invalid, unsupported, results}`.
  Each result: `citation`, `source`, `section`, `valid`, `supported`, `reason`,
  `resolved_via` (`exact_path | path_suffix | leaf_heading | *_ci | source_suffix |
  missing_*`), `source_via`, `section_paths`, `chunk_ids`, `ambiguous`,
  `quote_overlap`, `quote_supported`, `best_section_path`.
- **`rag_index_status()`** → live freshness report: `status` (`ok|stale|empty|
  unavailable`), `stale`, `reasons`, `corpus_chunks`/`corpus_sources`,
  `indexed_chunks`, `manifest_chunk_count`, `live_count`, `retrieval` mode +
  hybrid config, `embedding` (name, query-cache stats, ONNX threads).

## Citation validation and the evidence gate

`python/src/edap/rag/validation.py` is a real verifier, not a string check:

1. **Structural resolution** — a cited `file#section` must name a corpus file
   and resolve to a real Markdown heading/chunk. Resolution order: exact full
   heading path → `>`-separated path suffix → leaf heading, with
   case-insensitive fallbacks and a unique-basename source fallback. Leaf
   headings that exist under several variants (e.g. `Resolution`,
   `Diagnosis steps` in pod-pending) are flagged `ambiguous` and narrowed using
   the other citations in the same diagnosis; if a hint matches, the resolved
   path list shrinks to the hinted variant(s). Invalid citations report
   `missing_source`/`ambiguous_source`/`missing_section`/`missing_separator`/
   `empty_source_or_section` with the exact reason.
2. **Evidence-quote support** — when a quote (`Evidence.detail`) is supplied,
   the cited section's token set must cover ≥ `min_quote_overlap` (default 0.5)
   of the quote's content tokens; otherwise the citation is structurally valid
   but `supported=false` with `quote_not_supported` and the recorded overlap.
   For ambiguous leaves the best-covering candidate is recorded.
3. **Gate** — `evidence_gate(results, dense_top_score=...)` compares the best
   **dense cosine** (never the RRF fused score) against `RAG_GATE_MIN_SCORE`
   (default **0.45**; `0` disables; `RAG_GATE_ENABLED=false` disables). No
   results → `insufficient_evidence`/`no_results`; below threshold →
   `insufficient_evidence`/`low_score` with `action="force_insufficient_evidence"`
   and `margin`. Calibration from the 39 in-corpus queries + 6 out-of-corpus
   negatives: in-corpus top scores 0.5515–0.8394 (min 0.5515, p05 0.6056, p50
   0.7283); at 0.45 **0/39 in-corpus queries gated** and **5/6 negatives gated**
   (sourdough 0.111, vacation 0.141, quantum 0.275, postgres 0.338, billing
   0.419); `neg-rag-gap` (0.535) is the one that passes. 0.50 gives the same
   negatives but only a 0.05 margin; 0.35 leaves 2 negatives ungated.
4. **Policy application** — `apply_evidence_policy(diagnosis_dict, gate=...,
   require_citations=False)` drops unsupported runbook evidence items (invalid
   file/heading or low quote overlap; tool evidence is never dropped) and forces
   `status="insufficient_evidence"` (clears actions, `confidence ≤ 0.2`,
   `requires_approval=True`) when the gate blocks, when `require_citations=True`
   and no runbook citation survives, or when dropping citations leaves a
   `diagnosed` result with no evidence. It returns a new dict plus an
   `evidence_policy` report and never mutates the input. `drop_unsupported_citations`
   and `validate_evidence_entries` are available for finer-grained use.

**Integration status (honest):** the MCP response exposes `citations_valid`,
`validation` and `evidence_gate`, `validate_runbook_citations` is live and in
the agent's default/optional allowlist (memory/root updated `agent.py`), and the
agent prompt tells the model to respect gate/validation fields and to validate
citations before finishing. The deterministic `apply_evidence_policy` forcing
is **not yet wired into `agent.py`** (this task did not edit agent.py; owned by
memory/root), so `status="insufficient_evidence"` is currently enforced by the
prompt + model/tool calling, not by deterministic post-processing. Wiring is a
small change: call `apply_evidence_policy(diagnosis.model_dump(),
gate=last_search.evidence_gate, require_citations=True)` before
`Diagnosis.model_validate`; the helper and its tests are ready.

## Live index sync and operations

### Current state (final, 2026-12-20 ~15:02Z)

- Live FastMCP `:18065` serves **287 chunks / 22 sources** from
  `.edap/rag/chroma` (backend chroma, collection `edap_runbooks`, mode dense),
  rebuilt at 15:00:08Z from the final corpus; manifest
  `chunk_ids_sha256=9f2eff66…`; backup of the previous 217-chunk index kept at
  `.edap/rag/backups/chroma-217chunks-20261219T150008Z`. Verified live after the
  rebuild (probe `ok=true`, listening on 127.0.0.1:18065): `rag_index_status`
  `status=ok`, `live_count=287`, `corpus_chunks=287`, `corpus_sources=22`,
  `manifest_chunk_count=287`, `reasons=[]`, `embedding.query_cache.threads=12`,
  and `search_runbook` returned the expected sources at rank 1
  (`PlatformAggregatorDLQGrowth` → `platform-aggregator-dlq-growth.md#Drill (live, 2026-12-19)`
  0.7321; `PlatformGatewayWebhook5xx` 0.5698; `PlatformAgentExecutorConsumerDown`
  0.6172; pod-pending 0.7977).
- **The stale detector worked live:** at ~14:59Z, after sloobs added the 3
  operations runbooks, `rag_index_status` reported `status=stale`,
  `live_count=217`, `corpus_chunks=287`, `corpus_sources=22` with reasons
  (`manifest chunk_count=217 != current corpus chunks=287`, `live collection
  count=217 != current corpus chunks=287`, …). That prompted the final
  217→287 reindex; no code change was needed.
- Restart history that afternoon (each stop/start ~35–50s; only the `:18065`
  listener + its `edap.mcp_server` wrapper chain is stopped — never a wildcard
  kill of other agents' processes): 13:54:17–13:54:40Z index sync (131 → 217);
  14:20:10–14:20:45Z new RAG code (gate/validation/trace/tools); ~14:53Z
  12-thread ONNX heuristic; ~15:00:08–15:00:45Z index sync (217 → 287).
- Live MCP is detached (`scripts/rag_mcp_launch.ps1` via
  `Start-Process -WindowStyle Hidden`, log `logs/mcp-server.log`); verify the
  current PID with `Get-NetTCPConnection -LocalPort 18065` rather than assuming
  a PID (at wrap-up: launcher PID 16020, listener PID 44784). It exposes the 8
  tools listed above with the query cache enabled (maxsize 256, threads 12).
- Trace at wrap-up: 50+ records in `logs/retrieval/retrieval-trace.jsonl`
  (grows with live calls; negative probe recorded `gate=insufficient_evidence`,
  a post-restart call recorded `incident_id`/`action_id`).

### Stale-index detection

`edap.rag.health.index_status` is read-only and compares: current corpus chunk
ids (`build_chunks`), `chunks.jsonl` ids, `manifest.json` (`chunk_count`,
`chunk_ids_sha256`, `created_at`), and the live collection count.
`status` is `ok | stale | empty | unavailable` with human-readable `reasons`.
- On startup / first use, `RunbookRAG` logs a `WARNING` with the stale report
  (`stale_warning`) or an `INFO` "RAG index fresh: <chunks> chunks from <sources>
  sources" (287 / 22 at the final live index); the MCP `main()` also runs the
  check at startup.
- The same report is exposed by `rag_index_status` (and in `rag_index_status`
  output include retrieval mode, hybrid config, cache stats and threads).
- `scripts/reindex_rag.ps1` runs the check after rebuilding and aborts (auto-
  rolling back the backup) if it is not `ok`.

### Reindex / activate / rollback

`scripts/rag_mcp_launch.ps1` — foreground MCP launcher (sets `NO_PROXY`, temp on
`I:`, runs `.venv\Scripts\python.exe -m edap.mcp_server`, tees
`logs/mcp-server.log`).
`scripts/rag_mcp_probe.py` — read-only live probe: tools list,
`rag_index_status`, and 4 `search_runbook` checks (pod-pending + 3 platform
runbooks), exits non-zero on failure; `--json` for machine output.
`scripts/reindex_rag.ps1` — safe rebuild/activation:

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# 1) backup + rebuild Chroma to the current corpus + restart MCP + probe
./scripts/reindex_rag.ps1 -RestartMcp
# 2) code-only restart (no index change) — used for new RAG code / tools
./scripts/reindex_rag.ps1 -RestartOnly
# 3) rollback to the previous index (artifact backup) + restart + probe
./scripts/reindex_rag.ps1 -RollbackLatest -RestartMcp
#    or a specific backup directory
./scripts/reindex_rag.ps1 -Rollback .edap/rag/backups/chroma-131chunks-20261219T135417Z -RestartMcp
# 4) rebuild Qdrant activation index (Chroma untouched)
./scripts/qdrant-ingest.ps1 -Tag 2026-12-20
```

Backups kept under `.edap/rag/backups/` (full Chroma artifacts: `chroma.sqlite3`
+ vector dirs + `chunks.jsonl` + `manifest.json`):

- **`chroma-131chunks-20261219T135417Z/`** — pre-sync 131-chunk index (rollback
  target for the original live-sync step);
- **`chroma-217chunks-20261219T150008Z/`** — 217-chunk index replaced by the
  final 287-chunk rebuild.

Reindexing names each backup `chroma-<oldchunks>chunks-<UTCstamp>` and refuses
to touch anything outside `.edap/rag/`; if the health check fails after rebuild
it restores the backup automatically. Rollback restores the artifacts and
restarts `:18065` (or without `-RestartMcp` prints that a restart is needed).
Qdrant: artifacts are backed up, but the server-side collection is not part of
the artifact rollback — roll back by re-ingesting the previous corpus snapshot
(or re-run `qdrant-ingest.ps1`); the Chroma backups are the primary rollback
path.

Reindex runs: `logs/reindex-rag-20261219.log` (13:54Z, 131→217, health ok,
probe PASS), `logs/mcp-restart-20261219T1452.log` (14:53Z code-only restart,
probe PASS), `logs/reindex-rag-20261219T1500.log` (15:00Z, 217→287, health ok,
probe PASS), `logs/qdrant-ingest-2026-12-20.log` (217) and
`logs/qdrant-ingest-2026-12-20-final.log` (287).

## Retrieval trace

`edap.rag.trace` appends one JSON line per `search_runbook` call (the MCP path;
low-level store calls and eval scripts do not trace):

```json
{"schema_version":"1.0","timestamp":"2026-12-19T14:21:02.329328Z","trace_id":"…",
 "incident_id":"…","action_id":"…","query":"…","top_k":5,"category":null,
 "backend":"chroma","mode":"dense","fusion":null,"elapsed_ms":2.3,
 "dense_top_score":0.7321,"gate":{…},"validation":{…},"citations":["file#section",…],
 "results":[{"rank":1,"chunk_id":"…","citation":"file#section","source":"…",
             "section":"…","section_path":"…","category":"…","text":"<full chunk>",
             "score":0.7321}]}
```

- **Enable/disable:** `RAG_TRACE_ENABLED` (default `true`); path
  `RAG_TRACE_PATH` (default `logs/retrieval/retrieval-trace.jsonl`, relative to
  the repo root); `RAG_TRACE_MAX_BYTES` (default 5,000,000; when the next write
  would exceed it, the file rotates to `<path>.1`, one backup kept).
- **Incident/action id:** pass `incident_id`/`action_id` args on
  `search_runbook` (MCP tool supports both), or wrap agent calls with
  `edap.rag.trace.set_retrieval_context(incident_id=..., action_id=...)`, or
  set `RAG_TRACE_INCIDENT_ID`/`RAG_TRACE_ACTION_ID` as process fallbacks.
  Explicit args win over context/env. The caller (consumer/agent) must pass the
  ids; without them the fields are `null`.
- **No secrets:** only query text, corpus chunk text, scores/citations, gate/
  validation summaries and ids; no API keys or env values. Write failures are
  logged and never break a search (unit-tested). Trace records include the raw
  top-k results *and* the full chunk text — the raw payload the old E2 runs did
  not persist.

## Verification (2026-12-20)

### Tests

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# offline (includes 44 new RAG unit tests: cache, hybrid/BM25, validation/gate, trace)
.venv\Scripts\python.exe -m pytest python\tests -q
# live Chroma + live Qdrant RAG integration suites
$env:EDAP_RUN_RAG_INTEGRATION='1'; $env:EDAP_RUN_QDRANT_INTEGRATION='1'
.venv\Scripts\python.exe -m pytest python\tests\test_rag_search_integration.py python\tests\test_rag_qdrant_integration.py -q
```

| Run | Result |
|---|---|
| offline `pytest python\tests -q` | **136 passed, 44 skipped** (7.98s) |
| live Chroma + Qdrant RAG (`test_rag_search_integration.py` + `test_rag_qdrant_integration.py`) | **40 passed** — these suites build a fresh index from the current corpus (287 chunks at the final run) |

New tests: `test_rag_cache.py` (LRU eviction/stats, hit/miss, cache disable,
env config, thread-resolution), `test_rag_hybrid.py` (tokenizer, BM25 ranking &
category filter, RRF/weighted fusion, BM25-only recovery, dense fallback on
missing/stale/count-mismatch, env config, `create_store` default/wrap),
`test_rag_validation.py` (exact/suffix/leaf/case/source-suffix resolution,
invalid reasons, ambiguous-leaf narrowing, ambiguous source, quote support,
real-corpus headings, gate thresholds/env/disable, `apply_evidence_policy`
cases, corpus cache refresh), `test_rag_trace.py` (raw top-k JSONL, context/env
ids, disable, path, rotation, unwritable-target safety).

### Top-k and parity on 217 chunks

`eval/ragas/run_topk_parity.py` rebuilt fresh Chroma and Qdrant indexes from the
**217-chunk** snapshot and ran the 33-query set at top_k 3/5/8 (3 repeats each).
Artifacts: [`topk-2026-12-20.md`](../eval/results/topk-2026-12-20.md),
`eval/results/topk-2026-12-20.json` (the 214-chunk 2026-12-19 tables are kept).
(These are 217-snapshot numbers; the final live index is 287 chunks — see the
corpus drift table above.)

| Backend | top_k | source hit@k | source MRR | agent citation hit@k | citation MRR | latency mean / p95 ms |
|---|---|---|---|---|---|---|
| Chroma | 3 | 1.000 | 0.980 | 0.938 (15/16) | 0.771 | 7.8 / 21.9 |
| Chroma | 5 | 1.000 | 0.980 | **1.000 (16/16)** | 0.786 | 1.9 / 2.3 |
| Chroma | 8 | 1.000 | 0.980 | 1.000 | 0.786 | 1.9 / 2.3 |
| Qdrant | 3 | 1.000 | 0.980 | 0.938 (15/16) | 0.771 | 33.2 / 71.3 |
| Qdrant | 5 | 1.000 | 0.980 | **1.000 (16/16)** | 0.786 | 35.6 / 66.2 |
| Qdrant | 8 | 1.000 | 0.980 | 1.000 | 0.786 | 33.8 / 66.9 |

- Chroma/Qdrant parity at top-5 on 217: top-1 citation identical **33/33**;
  full top-5 citation list identical **33/33**; Jaccard mean **1.0000**; expected
  file hit agreement 33/33 and rank equal 33/33; citation-qrel hit agreement
  16/16 and rank equal 16/16; top-1 score abs diff mean/max **0.0/0.0**;
  category-filter citations identical.
- **Recommendation: keep top_k=5.** k=3 loses one cited section (15/16); k=5
  reaches 100%; k=8 gains nothing. (Same conclusion as the 214 snapshot.)
- Latency note: this run uses the production default (cache on + 12 threads), so
  `search()` latency is dominated by warm cache hits after the first repeat
  (Chroma ~1.9 ms, Qdrant ~35 ms) instead of the old 465–516 ms cold-embedding
  numbers. The first call per query and pure embedding cost are measured in the
  cache benchmark below.

### Cache / ONNX thread benchmark

`eval/ragas/run_cache_bench.py` on the then-live **217-chunk** Chroma index, 33
queries, cache disabled for the sweep: [`retrieval-cache-2026-12-20.md`](../eval/results/retrieval-cache-2026-12-20.md).
The saved run uses 2 interleaved rounds; the host is a shared desktop and the
first round was under external load. Quiet-round (round 2) embedding means:
**ORT default 509.5 ms**, 2 threads 78.3, 4 threads 41.4, 6 threads 28.8,
8 threads 23.4, **12 threads 18.0**, 16 threads 33.0, 24 threads 129.9 ms.
End-to-end `search()` (embedding + Chroma lookup), cache off vs on:

| Configuration | Mean / p95 ms | Notes |
|---|---|---|
| baseline: ORT default threads, no cache (quiet run) | **506.8 / 601.3** | matches the old top-k measurement (~465–470 ms) |
| tuned threads (12), no cache (quiet run) | **29.9 / 42.1** | ~17x faster; thread tuning alone |
| tuned threads + LRU cache (quiet run) | cold **21.2 / 28.3**, warm **1.8 / 2.2** | ~286x vs baseline on repeated queries |
| saved 2-round run (under load in round 1) | baseline 668.2 / 836.0; tuned 54.5 / 89.6; cold 56.8 / 110.1; warm 3.3 / 6.1 | same direction; see tool-load note in the artifact |

Cache stats in the saved run: 31 misses / 101 hits (33 query rows contain 31
unique texts; 2 duplicates hit during the cold pass; 99 warm repeats), hit rate
0.7652. Live MCP `rag_index_status` reported `threads=12`, cache enabled
maxsize 256. The gain is real but only for repeated query text; cold queries
still pay ~18–20 ms of embedding.

### Live MCP path

Post-restart probes (`scripts/reindex_rag.ps1 -RestartOnly` / `-RestartMcp` +
manual MCP calls). The detailed tool/gate/validate checks below were taken on
the 217-chunk live index (14:53Z, same code); the final 287-chunk rebuild
(15:00Z) re-ran the probe (`ok=true`: 4 expected sources at rank 1, index status
`ok`, `rag_index_status` `live_count=287`, `corpus_chunks=287`,
`corpus_sources=22`, `manifest_chunk_count=287`, `embedding.query_cache.threads=12`,
`retrieval.mode=dense`):

- tools: `calculate_capacity, k8s_describe, k8s_events, k8s_logs, query_metrics,
  rag_index_status, search_runbook, validate_runbook_citations`.
- `validate_runbook_citations`: valid pod-pending + platform-dlq citations
  resolve (`supported=true`, quote overlap 1.0); `#Not A Real Heading` →
  `missing_section`; `docs/nope.md#X` → `missing_source`.
- `search_runbook`: Pod Pending → `pod-pending.md#Variant A: Insufficient CPU`
  (0.7977); PlatformAggregatorDLQGrowth → `platform-aggregator-dlq-growth.md#Drill
  (live, 2026-12-19)` (0.7321); `citations_valid=true`, `evidence_gate.status=ok`;
  warm `retrieval.elapsed_ms` 2.3–2.8 ms, MCP round-trip ~70 ms including
  validation + trace; negative “how to bake sourdough…” → gate
  `insufficient_evidence` (0.1106 < 0.45).
- Traces persisted with `incident_id`/`action_id` when passed
  (`live-verify-inc`/`live-verify-act`; `post-restart-verify`), negative probe
  recorded, `RAG_TRACE_ENABLED=false` tested to write nothing.
- Stale-detector live check at 14:59Z (before the final rebuild): `status=stale`,
  `live_count=217`, `corpus_chunks=287`, `corpus_sources=22` with explicit
  reasons — the 217→287 drift was detected, not silent.

### RAGAS n=24

See [ragas.md](ragas.md) and
[`comparison-vs-n12.md`](../eval/results/ragas-2026-12-20/comparison-vs-n12.md).
Headline (real `ragas==0.4.4`, DeepSeek judge, isolated venv): n=24 primary
faithfulness 0.8237 (n=21), answer_relevancy 0.6774, context_precision 0.7247,
context_recall 0.8333; replicate faithfulness 0.7908 (n=23), 0.6663, 0.7248,
0.8333. vs n=12 (0.8337, 0.6724, 0.7274, 0.9167): recall is 0.8333 due to three
systematic OOM zeros + one unstable imagepull-01 flip per run, not a new
retrieval regression; details in ragas.md.

## Operational notes

- **Telemetry hang:** RAGAS posts anonymous usage events to
  `t.explodinggradients.com` from inside `agenerate()`; on this network the POST
  hung. Both the runner and `scripts/ragas-subset.ps1` set
  `RAGAS_DO_NOT_TRACK=true`; keep it set.
- **Do not kill by wildcard:** stop only the `:18065` listener plus ancestors
  whose command line matches `edap.mcp_server` (`reindex_rag.ps1` walks the
  parent chain; it stops the venv launcher + PowerShell/Tee wrapper). A broad
  `CommandLine -like '*edap.mcp_server*'` filter once killed the live launcher
  and had to be restarted.
- **Trace growth:** default 5 MB rotation keeps one `.1` backup; traces are in
  gitignored `logs/`.
- **Shared-host latency:** the cache/thread benchmark shows 2–3x round-to-round
  variance under desktop load; compare settings within a round and treat
  absolute ms as host-specific.
- **`RAG_TOP_K`** is documented in `.env.example`/Helm but `search_runbook`
  keeps the fixed default 5 (the agent calls pass 5); tuning confirms 5 is
  right.

## Remaining gaps

- **Deterministic gate not yet wired into `agent.py`.** The gate/validation
  fields and `validate_runbook_citations` are exposed and the prompt tells the
  model to respect them; `apply_evidence_policy` (force
  `insufficient_evidence`, drop unsupported citations) is implemented + tested
  but not called from the agent/consumer. Until then enforcement is
  prompt/tool-level, not deterministic post-processing. (Owned by memory/root;
  no agent.py edits in this task.)
- **Qdrant rollback** is artifact-only; the server collection is not snapshotted
  (re-ingest to roll back). Qdrant image is pinned by tag, not digest; no
  auth/TLS or payload index on `category` (fine for 217 points).
- **Hybrid is opt-in only.** It ties dense on the current 33+6 queries; no
  corpus where lexical retrieval is clearly needed has been evaluated live
  (only the unit-level BM25-only recovery case). Weighted fusion and BM25 weight
  0.5 hurt and are not recommended.
- **Corpus drift / eval snapshot:** the retrieval evaluations (top-k/parity,
  hybrid, cache bench) and RAGAS n=24 were measured on the **217-chunk** snapshot;
  the final live index and Qdrant activation index are **287 chunks** (3 new
  operations runbooks added at 14:55–14:56Z; no E2 answer cites them). They were
  not re-run on 287 (work paused); re-run the commands above if exact 287-point
  numbers are needed. The live index must be rebuilt whenever runbooks/docs
  change — `rag_index_status` detects this (verified live on the 217→287 drift),
  but nothing auto-rebuilds a stale index (`RAG_AUTO_INGEST` only builds an
  empty one). Re-run `./scripts/reindex_rag.ps1 -RestartMcp` after corpus edits.
- **RAGAS:** n=24, one judge model, one reference sentence per scenario, 3
  (primary) / 1 (replicate) faithfulness values missing due to judge output
  truncation (`max_tokens=1024`), reconstructed not raw top-k contexts for E2
  (trace only exists for MCP calls after 2026-12-19 14:20Z), no human review.
  The `oom-01/r3` reference-vs-evidence mismatch and the `oom-02` Variant-B
  citation gap are open follow-ups (scenario reference / agent prompt).
- **Trace ids:** `incident_id`/`action_id` are recorded only when the caller
  passes them (args / context / env). The MCP tool accepts them; `agent.py`
  does not yet pass the incident id into `search_runbook` (so agent-originated
  traces from E2-style runs will have null ids unless the agent layer sets the
  context).
- **ONNX thread auto** picks 12 on 24 logical CPUs; measured 18 ms vs 30 ms at 6
  and 23 ms at 8 on a quiet host, but under external load 12 can degrade
  (43 ms) — the choice is documented and overridable with `RAG_EMBED_THREADS`.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
$env:TMP='I:\DATA\学习\个人项目\event-driven-agent\logs\tmp'; $env:TEMP=$env:TMP

# rebuild live Chroma to the current corpus (+ backup, restart, live probe)
./scripts/reindex_rag.ps1 -RestartMcp
# code-only MCP restart + live probe (no index change)
./scripts/reindex_rag.ps1 -RestartOnly
# rollback
./scripts/reindex_rag.ps1 -RollbackLatest -RestartMcp

# Qdrant activation index (Chroma untouched)
./scripts/qdrant-ingest.ps1 -Tag 2026-12-20

# 33-query set + 24 RAGAS samples
.venv\Scripts\python.exe eval\ragas\build_dataset.py
# top-k tuning + Chroma/Qdrant parity on the current corpus (~1 min)
.venv\Scripts\python.exe eval\ragas\run_topk_parity.py
# dense vs hybrid comparison (~2 min)
.venv\Scripts\python.exe eval\ragas\run_hybrid_eval.py
# cache + ONNX thread benchmark
.venv\Scripts\python.exe eval\ragas\run_cache_bench.py
# RAGAS (isolated venv; RAGAS_DO_NOT_TRACK=true set by the wrapper)
./scripts/ragas-subset.ps1 -Tag 2026-12-20
./scripts/ragas-subset.ps1 -Tag 2026-12-20-r2
.venv\Scripts\python.exe eval\ragas\compare_ragas.py
```

## Files

- `python/src/edap/rag/embeddings.py` — ONNX provider, LRU query cache, thread tuning
- `python/src/edap/rag/hybrid.py` — BM25 index, RRF/weighted fusion, `HybridVectorStore`, dense fallback
- `python/src/edap/rag/validation.py` — citation resolver, quote support, evidence gate, `apply_evidence_policy`
- `python/src/edap/rag/trace.py` — raw top-k JSONL trace, context ids, rotation
- `python/src/edap/rag/health.py` — index freshness/stale detection, `chunk_ids_sha256`
- `python/src/edap/rag/service.py` — `RunbookRAG.retrieve`, gate/validation/trace integration, `validate_runbook_citations`, `rag_index_status`
- `python/src/edap/rag/store.py` — `SearchResult` hybrid components, `create_store(hybrid=...)`
- `python/src/edap/rag/ingest.py` — manifest `chunk_ids_sha256`, `retrieval`/`hybrid`
- `python/src/edap/mcp_server.py` — `search_runbook` new fields/args, `validate_runbook_citations`, `rag_index_status`, startup freshness check
- `python/tests/test_rag_cache.py`, `test_rag_hybrid.py`, `test_rag_validation.py`, `test_rag_trace.py`
- `scripts/reindex_rag.ps1`, `scripts/rag_mcp_launch.ps1`, `scripts/rag_mcp_probe.py`
- `eval/ragas/run_hybrid_eval.py`, `eval/ragas/run_cache_bench.py`, `eval/ragas/run_topk_parity.py`, `eval/ragas/build_dataset.py`, `eval/ragas/run_ragas.py`, `eval/ragas/compare_ragas.py`
- `eval/results/retrieval-hybrid-2026-12-20.{md,json}`, `eval/results/retrieval-cache-2026-12-20.{md,json}`, `eval/results/topk-2026-12-20.{md,json}`, `eval/results/ragas-2026-12-20/`, `eval/results/ragas-2026-12-20-r2/`
- `docs/rag.md` (this file), `docs/ragas.md`, `.env.example`
- `.edap/rag/backups/chroma-131chunks-20261219T135417Z/` (pre-sync 131) and `.edap/rag/backups/chroma-217chunks-20261219T150008Z/` (pre-287) — gitignored
- `logs/retrieval/retrieval-trace.jsonl`, `logs/mcp-server.log`, `logs/reindex-rag-20261219.log`, `logs/reindex-rag-20261219T1500.log`, `logs/qdrant-ingest-2026-12-20.log`, `logs/qdrant-ingest-2026-12-20-final.log` (gitignored)
- `eval/ragas/queries_topk.json` (33 queries, version 2026-12-20), `eval/ragas/samples.json` (24 samples)
