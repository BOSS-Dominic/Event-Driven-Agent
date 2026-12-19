"""Top-k tuning and Chroma-vs-Qdrant retrieval parity.

Builds the real corpus into both backends (fresh indexes from the same corpus
snapshot, same ONNX embedding model), runs the 33-query set from
``eval/ragas/queries_topk.json`` at top_k = 3/5/8 (3 timed repeats each) and
compares the two backends' top-5 citations and scores.

Outputs (default):
  - eval/results/topk-2026-12-19.json  (all per-query metrics + parity)
  - eval/results/topk-2026-12-19.md    (tables + recommendation)

Run with the project venv:
    .venv/Scripts/python.exe eval/ragas/run_topk_parity.py
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "python" / "src"))

from edap.rag.embeddings import get_embedding_provider
from edap.rag.ingest import build_index
from edap.rag.paths import find_repo_root
from edap.rag.store import create_store

VERSION = "2026-12-20"
DEFAULT_TOPK = 5


def first_rank(results: list[Any], predicate) -> int | None:
    for index, result in enumerate(results):
        if predicate(result):
            return index
    return None


def citation_matches(result: Any, entry: dict[str, Any]) -> bool:
    if result.citation in entry.get("expected_citations", []):
        return True
    return result.section_path in entry.get("expected_section_paths", [])


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * pct
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    weight = rank - low
    return ordered[low] * (1 - weight) + ordered[high] * weight


def latency_stats(values: list[float]) -> dict[str, float]:
    if not values:
        return {"n": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "max_ms": 0.0}
    return {
        "n": len(values),
        "mean_ms": round(statistics.fmean(values), 2),
        "p50_ms": round(percentile(values, 0.50), 2),
        "p95_ms": round(percentile(values, 0.95), 2),
        "max_ms": round(max(values), 2),
    }


def evaluate_query(store: Any, entry: dict[str, Any], topks: list[int], repeats: int) -> dict[str, Any]:
    """Run one query at each k; metrics from the first run, latency from all runs."""
    per_k: dict[str, Any] = {}
    for k in topks:
        timings: list[float] = []
        last_results: list[Any] = []
        for repeat in range(repeats):
            started = time.perf_counter()
            last_results = store.search(entry["query"], top_k=k, category=entry.get("category"))
            timings.append((time.perf_counter() - started) * 1000.0)
        # A per-store warm-up search ran before the timed loops, so every repeat
        # is included in the latency samples; metrics use the final repeat.
        source_rank = first_rank(
            last_results, lambda result: result.source == entry["expected_source"]
        )
        citation_rank = None
        if entry.get("expected_citations"):
            citation_rank = first_rank(
                last_results, lambda result: citation_matches(result, entry)
            )
        per_k[str(k)] = {
            "citation_expected": bool(entry.get("expected_citations")),
            "returned": len(last_results),
            "citations": [result.citation for result in last_results],
            "scores": [round(float(result.score), 4) for result in last_results],
            "source_hit": source_rank is not None,
            "source_rank": None if source_rank is None else source_rank + 1,
            "source_reciprocal_rank": 0.0 if source_rank is None else 1.0 / (source_rank + 1),
            "citation_hit": citation_rank is not None,
            "citation_rank": None if citation_rank is None else citation_rank + 1,
            "citation_reciprocal_rank": 0.0
            if citation_rank is None
            else 1.0 / (citation_rank + 1),
            "latency": latency_stats(timings),
            "latency_samples_ms": [round(value, 2) for value in timings],
        }
    return per_k


def aggregate(per_query: list[dict[str, Any]], topks: list[int]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for k in topks:
        key = str(k)
        rows = [row["results"][key] for row in per_query]
        subsets = {
            "all": rows,
            "test": [row["results"][key] for row in per_query if row["subset"] == "test"],
            "agent_e2": [
                row["results"][key] for row in per_query if row["subset"] == "agent_e2"
            ],
        }
        block: dict[str, Any] = {}
        for name, subset_rows in subsets.items():
            if not subset_rows:
                continue
            source_hits = sum(1 for row in subset_rows if row["source_hit"])
            # For test queries expected_citations is empty; they carry no citation qrels.
            has_citation_qrels = [row for row in subset_rows if row["citation_expected"]]
            citation_hits = sum(1 for row in has_citation_qrels if row["citation_hit"])
            source_ranks = [row["source_rank"] for row in subset_rows if row["source_rank"]]
            block[name] = {
                "n": len(subset_rows),
                "source_hit_rate": round(source_hits / len(subset_rows), 4),
                "source_mrr": round(
                    statistics.fmean(row["source_reciprocal_rank"] for row in subset_rows), 4
                ),
                "source_hit_count": source_hits,
                "source_rank_mean_when_hit": round(statistics.fmean(source_ranks), 2)
                if source_ranks
                else None,
                "citation_n": len(has_citation_qrels),
                "citation_hit_rate": round(citation_hits / len(has_citation_qrels), 4)
                if has_citation_qrels
                else None,
                "citation_mrr": round(
                    statistics.fmean(
                        row["citation_reciprocal_rank"] for row in has_citation_qrels
                    ),
                    4,
                )
                if has_citation_qrels
                else None,
                "latency": latency_stats(
                    [
                        sample
                        for row in subset_rows
                        for sample in row["latency_samples_ms"]
                    ]
                ),
            }
        summary[key] = block
    return summary


def compare_backends(
    chroma_rows: list[dict[str, Any]],
    qdrant_rows: list[dict[str, Any]],
    parity_k: int,
) -> dict[str, Any]:
    key = str(parity_k)
    per_query: list[dict[str, Any]] = []
    for chroma_row, qdrant_row in zip(chroma_rows, qdrant_rows):
        c = chroma_row["results"][key]
        q = qdrant_row["results"][key]
        c_cits = c["citations"]
        q_cits = q["citations"]
        c_set, q_set = set(c_cits), set(q_cits)
        union = c_set | q_set
        jaccard = len(c_set & q_set) / len(union) if union else 1.0
        c_scores = dict(zip(c_cits, c["scores"]))
        q_scores = dict(zip(q_cits, q["scores"]))
        shared = [citation for citation in c_cits if citation in q_scores]
        score_diffs = [abs(c_scores[citation] - q_scores[citation]) for citation in shared]
        per_query.append(
            {
                "id": chroma_row["id"],
                "subset": chroma_row["subset"],
                "query": chroma_row["query"],
                "citation_expected": bool(chroma_row.get("citation_expected")),
                "top1_citation_equal": bool(c_cits and q_cits and c_cits[0] == q_cits[0]),
                "topk_citation_list_equal": c_cits == q_cits,
                "topk_citation_set_jaccard": round(jaccard, 4),
                "topk_citation_overlap": len(c_set & q_set),
                "top1_score_abs_diff": round(
                    abs(c["scores"][0] - q["scores"][0]), 6
                )
                if c["scores"] and q["scores"]
                else None,
                "shared_citation_score_mean_abs_diff": round(
                    statistics.fmean(score_diffs), 6
                )
                if score_diffs
                else None,
                "source_hit_agree": c["source_hit"] == q["source_hit"],
                "source_rank_equal": c["source_rank"] == q["source_rank"],
                "citation_hit_agree": c["citation_hit"] == q["citation_hit"],
                "citation_rank_equal": c["citation_rank"] == q["citation_rank"],
            }
        )
    total = len(per_query)
    if not total:
        return {}
    list_equal = sum(1 for row in per_query if row["topk_citation_list_equal"])
    top1_equal = sum(1 for row in per_query if row["top1_citation_equal"])
    source_hit_agree = sum(1 for row in per_query if row["source_hit_agree"])
    source_rank_equal = sum(1 for row in per_query if row["source_rank_equal"])
    # Only agent queries carry section-level citation qrels; the 17 test
    # queries would trivially agree (both backends "miss").
    citation_rows = [row for row in per_query if row["citation_expected"]]
    citation_hit_agree = sum(1 for row in citation_rows if row["citation_hit_agree"])
    citation_rank_equal = sum(1 for row in citation_rows if row["citation_rank_equal"])
    top1_diffs = [row["top1_score_abs_diff"] for row in per_query if row["top1_score_abs_diff"] is not None]
    shared_diffs = [
        row["shared_citation_score_mean_abs_diff"]
        for row in per_query
        if row["shared_citation_score_mean_abs_diff"] is not None
    ]
    return {
        "n_queries": total,
        "parity_k": parity_k,
        "top1_citation_equal_count": top1_equal,
        "top1_citation_equal_rate": round(top1_equal / total, 4),
        "topk_citation_list_equal_count": list_equal,
        "topk_citation_list_equal_rate": round(list_equal / total, 4),
        "topk_citation_set_jaccard_mean": round(
            statistics.fmean(row["topk_citation_set_jaccard"] for row in per_query), 4
        ),
        "topk_citation_set_jaccard_min": min(
            row["topk_citation_set_jaccard"] for row in per_query
        ),
        "top1_score_abs_diff_mean": round(statistics.fmean(top1_diffs), 6)
        if top1_diffs
        else None,
        "top1_score_abs_diff_max": round(max(top1_diffs), 6) if top1_diffs else None,
        "shared_citation_score_abs_diff_mean": round(statistics.fmean(shared_diffs), 6)
        if shared_diffs
        else None,
        "source_hit_agree_count": source_hit_agree,
        "source_hit_agree_rate": round(source_hit_agree / total, 4),
        "source_rank_equal_count": source_rank_equal,
        "source_rank_equal_rate": round(source_rank_equal / total, 4),
        "citation_qrel_n": len(citation_rows),
        "citation_hit_agree_count": citation_hit_agree,
        "citation_hit_agree_rate": round(citation_hit_agree / len(citation_rows), 4)
        if citation_rows
        else None,
        "citation_rank_equal_count": citation_rank_equal,
        "citation_rank_equal_rate": round(citation_rank_equal / len(citation_rows), 4)
        if citation_rows
        else None,
        "per_query": per_query,
    }


def write_markdown(path: Path, payload: dict[str, Any], topks: list[int]) -> None:
    lines: list[str] = []
    config = payload["config"]
    lines.append(f"# Top-k tuning and Chroma/Qdrant parity ({VERSION})")
    lines.append("")
    lines.append(f"Generated: {payload['generated_at']}")
    lines.append("")
    lines.append("## Setup")
    lines.append("")
    lines.append(f"- Corpus: {config['corpus_chunks']} chunks from the live `runbooks/`, `reports/` and `docs/architecture.md` snapshot.")
    lines.append(f"- Embedding: {config['embedding']} (same vectors for both backends).")
    lines.append(f"- Queries: {config['query_count']} ({config['query_subsets']}).")
    lines.append(f"- top_k: {', '.join(str(k) for k in topks)}; {config['repeats']} timed repeats per (query, k) after one per-store warm-up call.")
    lines.append(f"- Chroma index: `{config['chroma']['persist_dir']}` (collection `{config['collection']}`).")
    if payload.get("qdrant_available"):
        lines.append(f"- Qdrant: `{config['qdrant']['url']}` collection `{config['collection']}` (image `qdrant/qdrant:v1.15.5`), artifacts `{config['qdrant']['persist_dir']}`.")
    else:
        lines.append(f"- Qdrant: **unavailable** in this run: `{payload.get('qdrant_error')}`; only Chroma results are reported.")
    lines.append("")
    lines.append("## Retrieval metrics by top_k")
    lines.append("")
    lines.append("`source_hit@k`: expected runbook file appears in top-k. `source_mrr`: reciprocal rank of the expected file. `citation_hit@k`: a cited runbook section (file#section, as cited by the E2 answer) appears in top-k — agent queries only (17 test queries have no section qrels). `latency`: per `search()` call (query embedding + ANN lookup).")
    lines.append("")
    for backend, summary in payload["summary"].items():
        lines.append(f"### {backend}")
        lines.append("")
        lines.append("| top_k | subset | n | source hit@k | source MRR | citation hit@k | citation MRR | latency mean ms | latency p95 ms |")
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for k in topks:
            block = summary[str(k)]
            for subset in ("all", "test", "agent_e2"):
                if subset not in block:
                    continue
                row = block[subset]
                cit_hit = "n/a" if row["citation_hit_rate"] is None else f"{row['citation_hit_rate']:.3f}"
                cit_mrr = "n/a" if row["citation_mrr"] is None else f"{row['citation_mrr']:.3f}"
                lines.append(
                    f"| {k} | {subset} | {row['n']} | {row['source_hit_rate']:.3f} | {row['source_mrr']:.3f} | {cit_hit} | {cit_mrr} | {row['latency']['mean_ms']:.1f} | {row['latency']['p95_ms']:.1f} |"
                )
        lines.append("")
    if payload.get("parity"):
        parity = payload["parity"]
        lines.append("## Chroma vs Qdrant parity (top-5 citations)")
        lines.append("")
        lines.append(f"- Queries compared: {parity['n_queries']} at top_k={parity['parity_k']}.")
        lines.append(f"- Top-1 citation identical: {parity['top1_citation_equal_count']}/{parity['n_queries']} ({parity['top1_citation_equal_rate']:.1%}).")
        lines.append(f"- Full top-5 citation list identical (incl. order): {parity['topk_citation_list_equal_count']}/{parity['n_queries']} ({parity['topk_citation_list_equal_rate']:.1%}).")
        lines.append(f"- Mean top-5 citation-set Jaccard: {parity['topk_citation_set_jaccard_mean']:.4f} (min {parity['topk_citation_set_jaccard_min']:.4f}).")
        lines.append(f"- Expected-file hit agreement: {parity['source_hit_agree_count']}/{parity['n_queries']} ({parity['source_hit_agree_rate']:.1%}); rank equal: {parity['source_rank_equal_count']}/{parity['n_queries']}.")
        lines.append(f"- Citation-qrel hit agreement: {parity['citation_hit_agree_count']}/{parity['citation_qrel_n']} ({parity['citation_hit_agree_rate']:.1%}); rank equal: {parity['citation_rank_equal_count']}/{parity['citation_qrel_n']}. (Only the 16 agent queries carry section-level qrels; the 17 test queries have file-level qrels only.)")
        lines.append(f"- Top-1 score absolute difference: mean {parity['top1_score_abs_diff_mean']}, max {parity['top1_score_abs_diff_max']} (cosine similarity, Chroma `1-distance` vs Qdrant COSINE score; computed on the 4-decimal scores recorded in the JSON).")
        lines.append(f"- Shared-citation score absolute difference: mean {parity['shared_citation_score_abs_diff_mean']}.")
        lines.append("")
        diffs = [
            row
            for row in parity["per_query"]
            if not row["topk_citation_list_equal"]
        ]
        if diffs:
            lines.append("Queries whose top-5 citation list differed:")
            lines.append("")
            lines.append("| query id | query | top1 equal | Jaccard | source hit agree | citation hit agree |")
            lines.append("|---|---|---|---|---|---|")
            for row in diffs:
                lines.append(
                    f"| {row['id']} | {row['query'][:60]} | {row['top1_citation_equal']} | {row['topk_citation_set_jaccard']:.2f} | {row['source_hit_agree']} | {row['citation_hit_agree']} |"
                )
            lines.append("")
    if payload.get("category_filter"):
        cf = payload["category_filter"]
        lines.append("## Category filter parity")
        lines.append("")
        lines.append(f"Query: `{cf['query']}` category=`{cf['category']}` top_k={cf['top_k']}.")
        lines.append("")
        for backend in ("chroma", "qdrant"):
            if backend in cf:
                lines.append(f"- {backend}: {cf[backend]['citations']}")
        lines.append("")
    lines.append("## Raw artifacts")
    lines.append("")
    lines.append(f"- JSON: `{payload['artifacts']['json']}`")
    lines.append("- Queries: `eval/ragas/queries_topk.json`")
    lines.append(f"- Index artifacts: `{config['chroma']['persist_dir']}`, `{config['qdrant']['persist_dir'] if config.get('qdrant', {}).get('persist_dir') else 'n/a'}`")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries", default=str(REPO / "eval" / "ragas" / "queries_topk.json"))
    parser.add_argument("--out-json", default=str(REPO / "eval" / "results" / f"topk-{VERSION}.json"))
    parser.add_argument("--out-md", default=str(REPO / "eval" / "results" / f"topk-{VERSION}.md"))
    parser.add_argument("--work-dir", default=str(REPO / "logs" / "rag-eval"))
    parser.add_argument("--collection", default="edap_runbooks_eval")
    parser.add_argument("--qdrant-url", default=os.getenv("RAG_QDRANT_URL", "http://127.0.0.1:6333"))
    parser.add_argument("--topks", default="3,5,8")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--parity-k", type=int, default=5)
    parser.add_argument("--skip-qdrant", action="store_true")
    parser.add_argument("--skip-chroma", action="store_true")
    args = parser.parse_args()

    topks = [int(part) for part in args.topks.split(",")]
    queries = json.loads(Path(args.queries).read_text("utf-8"))["queries"]
    work_dir = Path(args.work_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    repo = find_repo_root()

    embedding = get_embedding_provider()
    config: dict[str, Any] = {
        "version": VERSION,
        "corpus_chunks": None,
        "embedding": getattr(embedding, "name", "unknown"),
        "query_count": len(queries),
        "query_subsets": dict(defaultdict(int, {})),
        "topks": topks,
        "repeats": args.repeats,
        "parity_k": args.parity_k,
        "collection": args.collection,
        "chroma": {},
        "qdrant": {},
    }
    subsets: dict[str, int] = defaultdict(int)
    for entry in queries:
        subsets[entry["subset"]] += 1
    config["query_subsets"] = dict(subsets)

    stores: dict[str, Any] = {}
    manifests: dict[str, dict[str, Any]] = {}
    qdrant_error: str | None = None

    if not args.skip_chroma:
        chroma_dir = work_dir / "chroma"
        chroma_store = create_store(
            backend="chroma",
            persist_dir=chroma_dir,
            collection=args.collection,
            embedding=embedding,
        )
        manifests["chroma"] = build_index(
            root=repo,
            persist_path=chroma_dir,
            collection=args.collection,
            force=True,
            store=chroma_store,
            backend="chroma",
        )
        stores["chroma"] = chroma_store
        config["chroma"] = {
            "persist_dir": str(chroma_dir),
            "count": chroma_store.count(),
        }

    if not args.skip_qdrant:
        qdrant_dir = work_dir / "qdrant"
        try:
            qdrant_store = create_store(
                backend="qdrant",
                persist_dir=qdrant_dir,
                collection=args.collection,
                embedding=embedding,
                qdrant_url=args.qdrant_url,
            )
            qdrant_store.reset()
            manifests["qdrant"] = build_index(
                root=repo,
                persist_path=qdrant_dir,
                collection=args.collection,
                force=True,
                store=qdrant_store,
                backend="qdrant",
            )
            count = qdrant_store.count()
            if count <= 0:
                raise RuntimeError("Qdrant collection is empty after ingest")
            stores["qdrant"] = qdrant_store
            config["qdrant"] = {
                "url": args.qdrant_url,
                "persist_dir": str(qdrant_dir),
                "count": count,
            }
        except Exception as exc:  # noqa: BLE001 - recorded and reported honestly
            qdrant_error = f"{type(exc).__name__}: {exc}"
            print(f"[warn] Qdrant unavailable, continuing with Chroma only: {qdrant_error}")

    if not stores:
        raise SystemExit("no vector store available")
    config["corpus_chunks"] = manifests[next(iter(manifests))]["chunk_count"]

    # Warm up (loads ONNX session + opens connections), excluded from latency.
    for name, store in stores.items():
        started = time.perf_counter()
        store.search("warmup pod pending", top_k=3)
        print(f"[warmup] {name}: {(time.perf_counter() - started) * 1000:.1f} ms")

    results_by_backend: dict[str, dict[str, Any]] = {}
    for name, store in stores.items():
        per_query: list[dict[str, Any]] = []
        started = time.perf_counter()
        for entry in queries:
            per_query.append(
                {
                    "id": entry["id"],
                    "subset": entry["subset"],
                    "query": entry["query"],
                    "expected_source": entry["expected_source"],
                    "expected_citations": entry.get("expected_citations", []),
                    "expected_section_paths": entry.get("expected_section_paths", []),
                    "citation_expected": bool(entry.get("expected_citations")),
                    "results": evaluate_query(store, entry, topks, args.repeats),
                }
            )
        elapsed = time.perf_counter() - started
        print(f"[{name}] {len(queries)} queries x top_k {topks} in {elapsed:.1f}s")
        results_by_backend[name] = {
            "per_query": per_query,
            "summary": aggregate(per_query, topks),
        }

    status: dict[str, Any] = {
        "version": VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "config": config,
        "qdrant_available": "qdrant" in stores,
        "qdrant_error": qdrant_error,
        "manifests": manifests,
        "summary": {
            name: block["summary"] for name, block in results_by_backend.items()
        },
        "queries": {
            name: block["per_query"] for name, block in results_by_backend.items()
        },
    }

    parity = None
    if "chroma" in results_by_backend and "qdrant" in results_by_backend:
        parity = compare_backends(
            results_by_backend["chroma"]["per_query"],
            results_by_backend["qdrant"]["per_query"],
            args.parity_k,
        )
        status["parity"] = parity

    # Category-filter parity (smoke check that both backends filter identically).
    category_check: dict[str, Any] = {
        "query": "vllm kv cache",
        "category": "vllm",
        "top_k": 3,
    }
    for name, store in stores.items():
        filtered = store.search("vllm kv cache", top_k=3, category="vllm")
        category_check[name] = {
            "citations": [result.citation for result in filtered],
            "categories": [result.category for result in filtered],
        }
    status["category_filter"] = category_check

    out_json = Path(args.out_json)
    out_md = Path(args.out_md)
    out_json.parent.mkdir(parents=True, exist_ok=True)
    status["artifacts"] = {"json": str(out_json), "md": str(out_md)}
    out_json.write_text(json.dumps(status, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    write_markdown(out_md, status, topks)

    # Report and clean the Qdrant eval collection; Chroma artifacts stay in logs.
    for name, store in stores.items():
        if name == "qdrant":
            store.reset()
            print(f"[cleanup] deleted Qdrant eval collection `{args.collection}`")
    print(f"wrote {out_json}")
    print(f"wrote {out_md}")
    for name, summary in status["summary"].items():
        print(f"--- {name} ---")
        for k in topks:
            all_block = summary[str(k)]["all"]
            print(
                f"  k={k} source_hit@{k}={all_block['source_hit_rate']:.3f} "
                f"source_mrr={all_block['source_mrr']:.3f} "
                f"agent citation_hit={summary[str(k)]['agent_e2']['citation_hit_rate']} "
                f"latency_mean={all_block['latency']['mean_ms']}ms"
            )
    if parity:
        print(
            f"--- parity top-{parity['parity_k']} --- "
            f"top1_equal={parity['top1_citation_equal_rate']:.3f} "
            f"list_equal={parity['topk_citation_list_equal_rate']:.3f} "
            f"jaccard_mean={parity['topk_citation_set_jaccard_mean']:.4f} "
            f"source_hit_agree={parity['source_hit_agree_rate']:.3f} "
            f"top1_score_diff_mean={parity['top1_score_abs_diff_mean']}"
        )


if __name__ == "__main__":
    main()
