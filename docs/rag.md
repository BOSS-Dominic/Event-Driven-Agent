# Runbook RAG (Day 4)

RAG is the agent's fourth tool, not a separate application. It runs inside the
Python FastMCP server (`search_runbook`); the other tools remain Prometheus/K8s
through the Go gRPC tool-service.

```
runbooks/ + reports/ + docs/architecture.md
        -> Markdown heading chunks -> local ONNX embeddings -> Chroma
agent -> MCP search_runbook -> ranked chunks + citations (file#section)
```

## Corpus (real Markdown documents)

- `runbooks/kubernetes/`: pod pending, crashloop, OOMKilled, image pull, PVC
  pending, HTTP 5xx
- `runbooks/kafka/`: consumer lag and Kafka operations/replay
- `runbooks/vllm/`: TTFT degradation
- `runbooks/operations/`: capacity planning and incident triage
- `reports/vllm/`: real RTX 5070 Ti / Qwen2.5-1.5B benchmark report (from the
  same machine's `llm-serving-stack` project; provenance recorded in the file)
- `docs/architecture.md`: system architecture and semantics

The corpus is checked into the repository; the index is local and gitignored
(`.edap/`). `build_chunks` reports 121 chunks from the current corpus
(kubernetes 49, docs 25, operations 19, kafka 14, vllm 9, reports 5).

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

## Embedding and vector store

- Default embedding: Chroma's bundled **ONNX all-MiniLM-L6-v2** (384-dim, CPU,
  no API key). It is computed by `edap.rag.embeddings` so a second backend can
  reuse the same vectors.
- Default store: persistent **Chroma** collection `edap_runbooks` at
  `.edap/rag/chroma` (cosine space). `RAG_VECTOR_STORE` is the switch point for
  Qdrant (Tier 2 / Day 6); the store interface is in `edap/rag/store.py`.
- `RAG_AUTO_INGEST=true` lets the MCP server build the index on first search if
  the collection is empty. For predictable demo timing, prebuild it with:

```bash
python -m edap.rag.ingest          # rebuild
python -m edap.rag.ingest --no-rebuild
```

The resulting directory contains `manifest.json` (embedding model, chunk count,
categories, sources, config) and `chunks.jsonl` (for inspection/evaluation).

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
| docs`). `top_k` is clamped to 1–10. `search_runbook` is in the agent's default
tool allowlist; the finalize prompt requires citations with `source#section`,
and the agent must say when no relevant runbook was retrieved.

## Verification (2026-12-18)

- Unit tests: heading-aware parsing/code fences, chunk bounds/overlap,
  deterministic chunk IDs, corpus categories (`tests/test_rag_chunking.py`, 3
  tests passing).
- Live retrieval integration (`test_rag_search_integration.py`, gated by
  `EDAP_RUN_RAG_INTEGRATION=1`): builds the real index, then checks 17
  symptom-style queries (all expected runbooks/reports appear in the top 5),
  a category filter and the persisted manifest/chunks. **20 RAG tests passed**
  (17 parametrized queries + 3 checks).
- The real ONNX model download is ~79 MB and is cached at
  `~/.cache/chroma/onnx_models/all-MiniLM-L6-v2/`; on this network the first
  download was slow (~10 min), so the index was prebuilt with
  `python -m edap.rag.ingest` before the live runs.
- `search_runbook` is exposed by the FastMCP server (six tools total) and was
  used in live agent runs. Example citations returned and used by DeepSeek:
  - `runbooks/kubernetes/pod-pending.md#Variant B: nodeSelector / taint mismatch`
  - `runbooks/kubernetes/pod-pending.md#Resolution`
  - with a real `pvc_pending` incident, `search_runbook` was among the tools
    called by the agent before it produced an action.
- The full Python suite is **48 passed** (24 unit + 24 live integration
  including the 20 RAG retrieval checks and 4 MCP checks).

## Evaluation plan (remaining)

- Retrieval metrics on a dedicated question set: recall hit (expected source/
  keyword in top-k), citation hit, top-k tuning over 3/5/8; report all three.
- Answer-quality metrics (root-cause accuracy, refusal rate) with RAG on/off come
  from the 16-scenario evaluation; RAGAS (faithfulness/context precision) is a
  Tier 2 subset using the real model.
- The no-mock rule applies: retrieval recall can be measured without an LLM, but
  answer correctness/citation quality in responses must be measured with the
  real model (DeepSeek), not a stub.
