"""Dense vs hybrid (BM25 + dense fusion) retrieval comparison on 33+ queries.

Builds fresh indexes of the current corpus into Chroma and Qdrant (the same
deterministic 217-chunk snapshot; the live index is not touched), then runs:

- 33-query set from ``eval/ragas/queries_topk.json`` (17 test + 16 E2 agent
  queries) and 6 additional platform-runbook queries for the corpus additions;
- modes: dense (cosine), hybrid RRF (default weights/k), hybrid RRF with a
  reduced BM25 weight, and hybrid weighted fusion;
- per mode: cold-cache and warm-cache query latency, source hit@5 / MRR, agent
  citation hit@5 / MRR, top-1 citation changes vs dense, dense top-score
  distribution and negative-query scores for calibrating the evidence gate.

Run with the project venv (Qdrant must be up on RAG_QDRANT_URL):

    .venv/Scripts/python.exe eval/ragas/run_hybrid_eval.py

Outputs: eval/results/retrieval-hybrid-<Tag>.json / .md
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "python" / "src"))
sys.path.insert(0, str(REPO / "eval" / "ragas"))

from edap.rag.embeddings import get_embedding_provider
from edap.rag.hybrid import HybridConfig, HybridVectorStore
from edap.rag.ingest import build_index
from edap.rag.paths import find_repo_root
from edap.rag.store import create_store
from edap.rag.validation import evidence_gate, gate_min_score
from run_topk_parity import (
    citation_matches,
    first_rank,
    latency_stats,
    percentile,
)

VERSION = "2026-12-20"

# Extra queries covering the platform-* runbooks added after the 214 snapshot
# (the 33-query set predates them). Not part of the 33-query comparison.
EXTRA_QUERIES: list[dict[str, Any]] = [
    {
        "id": "platform-dlq",
        "query": "PlatformAggregatorDLQGrowth aggregator dead letter poison raw_events",
        "expected_source": "runbooks/operations/platform-aggregator-dlq-growth.md",
    },
    {
        "id": "platform-retry",
        "query": "PlatformAggregatorRetryErrors aggregator retry errors Redis idempotency",
        "expected_source": "runbooks/operations/platform-aggregator-retry-errors.md",
    },
    {
        "id": "platform-stalled",
        "query": "PlatformAggregatorStalled aggregator not processing lag high",
        "expected_source": "runbooks/operations/platform-aggregator-stalled.md",
    },
    {
        "id": "platform-gateway",
        "query": "PlatformGatewayWebhook5xx gateway webhook 5xx errors",
        "expected_source": "runbooks/operations/platform-gateway-webhook-5xx.md",
    },
    {
        "id": "platform-lag-exporter",
        "query": "PlatformLagExporterDown lag exporter down consumer lag metrics missing",
        "expected_source": "runbooks/operations/platform-lag-exporter-down.md",
    },
    {
        "id": "platform-consumer-down",
        "query": "PlatformAgentExecutorConsumerDown agent executor consumer down",
        "expected_source": "runbooks/operations/platform-agent-executor-consumer-down.md",
    },
]

# Out-of-corpus / low-overlap queries used only to calibrate the evidence gate
# (not part of retrieval hit metrics).
NEGATIVE_QUERIES: list[dict[str, str]] = [
    {"id": "neg-sourdough", "query": "how to bake sourdough bread at home"},
    {"id": "neg-billing", "query": "kubernetes cluster cost optimization billing invoice"},
    {"id": "neg-postgres", "query": "configure postgres streaming replication slots"},
    {"id": "neg-quantum", "query": "quantum computing qubit error correction surface code"},
    {"id": "neg-vacation", "query": "employee vacation policy and parental leave"},
    {
        "id": "neg-rag-gap",
        "query": "KubeNodeDiskIOJitter disk I/O jitter on aiops-worker node",
    },
]

DEFAULT_MODES: list[dict[str, Any]] = [
    {"name": "dense", "kind": "dense"},
    {
        "name": "hybrid_rrf",
        "kind": "hybrid",
        "config": {
            "fusion": "rrf",
            "rrf_k": 60,
            "dense_weight": 1.0,
            "bm25_weight": 1.0,
        },
    },
    {
        "name": "hybrid_rrf_bm25_0.5",
        "kind": "hybrid",
        "config": {
            "fusion": "rrf",
            "rrf_k": 60,
            "dense_weight": 1.0,
            "bm25_weight": 0.5,
        },
    },
    {
        "name": "hybrid_weighted",
        "kind": "hybrid",
        "config": {
            "fusion": "weighted",
            "rrf_k": 60,
            "dense_weight": 1.0,
            "bm25_weight": 1.0,
        },
    },
]


def make_config(spec: dict[str, Any]) -> HybridConfig:
    config = spec.get("config") or {}
    return HybridConfig(
        enabled=True,
        fusion=config.get("fusion", "rrf"),
        rrf_k=int(config.get("rrf_k", 60)),
        dense_weight=float(config.get("dense_weight", 1.0)),
        bm25_weight=float(config.get("bm25_weight", 1.0)),
        pool=int(config.get("pool", 20)),
    )


def query_entry(entry: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": entry["id"],
        "subset": entry.get("subset", "extra"),
        "query": entry["query"],
        "expected_source": entry["expected_source"],
        "expected_citations": entry.get("expected_citations", []),
        "expected_section_paths": entry.get("expected_section_paths", []),
        "citation_expected": bool(entry.get("expected_citations")),
    }


def rank_result(results: list[Any], entry: dict[str, Any]) -> dict[str, Any]:
    source_rank = first_rank(
        results, lambda result: result.source == entry["expected_source"]
    )
    citation_rank = None
    if entry["expected_citations"]:
        citation_rank = first_rank(
            results, lambda result: citation_matches(result, entry)
        )
    return {
        "returned": len(results),
        "citations": [result.citation for result in results],
        "scores": [round(float(result.score), 6) for result in results],
        "dense_scores": [
            None if result.dense_score is None else round(float(result.dense_score), 6)
            for result in results
        ],
        "source_hit": source_rank is not None,
        "source_rank": None if source_rank is None else source_rank + 1,
        "source_reciprocal_rank": 0.0 if source_rank is None else 1.0 / (source_rank + 1),
        "citation_hit": citation_rank is not None,
        "citation_rank": None if citation_rank is None else citation_rank + 1,
        "citation_reciprocal_rank": 0.0
        if citation_rank is None
        else 1.0 / (citation_rank + 1),
    }


def run_mode(
    dense_store: Any,
    mode: dict[str, Any],
    queries: list[dict[str, Any]],
    *,
    top_k: int,
    repeats: int,
) -> dict[str, Any]:
    """Run one retrieval mode: warm-up -> cold pass -> warm timed repeats."""
    wrapper = None
    if mode["kind"] == "hybrid":
        wrapper = HybridVectorStore(dense_store, config=make_config(mode))
        searcher = wrapper
    else:
        searcher = dense_store
    embedding = dense_store.embedding
    cache = getattr(embedding, "cache", None)

    # Warm-up (model load, ONNX session, BM25 index); excluded from timings.
    searcher.search("warmup pod pending", top_k=3)
    if cache is not None:
        cache.clear()

    per_query: list[dict[str, Any]] = []
    cold_ms: list[float] = []
    # Cold pass: each distinct query is a cache miss (first time seen).
    for entry in queries:
        started = time.perf_counter()
        results = searcher.search(entry["query"], top_k=top_k)
        elapsed = (time.perf_counter() - started) * 1000.0
        cold_ms.append(elapsed)
        meta = dict(getattr(wrapper, "last_meta", None) or {}) if wrapper else {}
        dense_top = meta.get("dense_top_score")
        if dense_top is None and results:
            dense_top = max(
                result.dense_score if result.dense_score is not None else result.score
                for result in results
            )
        row = rank_result(results, entry)
        row.update(
            {
                "id": entry["id"],
                "subset": entry["subset"],
                "query": entry["query"],
                "citation_expected": entry["citation_expected"],
                "mode": mode["name"],
                "cold_ms": round(elapsed, 2),
                "dense_top_score": None if dense_top is None else round(float(dense_top), 6),
                "retrieval_mode": meta.get("mode", "dense") if wrapper else "dense",
                "fusion": meta.get("fusion") if wrapper else None,
                "bm25_candidate_count": meta.get("bm25_candidate_count") if wrapper else None,
                "dense_candidate_count": meta.get("dense_candidate_count") if wrapper else None,
            }
        )
        per_query.append(row)

    # Warm pass: repeated queries hit the LRU cache; timed repeats per query.
    warm_ms: list[float] = []
    for entry in queries:
        row = next(item for item in per_query if item["id"] == entry["id"])
        last: list[Any] = []
        for _ in range(repeats):
            started = time.perf_counter()
            last = searcher.search(entry["query"], top_k=top_k)
            warm_ms.append((time.perf_counter() - started) * 1000.0)
        # Metrics are taken from the final warm repeat (identical results on a
        # cache hit; this also covers any non-cache ranking nondeterminism).
        row.update(rank_result(last, entry))
        row["warm_ms"] = round(statistics.fmean(warm_ms[-repeats:]), 2)
    cache_stats = {}
    if cache is not None:
        cache_stats = cache.stats()
    return {
        "mode": mode["name"],
        "kind": mode["kind"],
        "config": make_config(mode).to_dict() if mode["kind"] == "hybrid" else None,
        "top_k": top_k,
        "repeats": repeats,
        "cache_stats": cache_stats,
        "per_query": per_query,
        "cold_latency": latency_stats(cold_ms),
        "warm_latency": latency_stats(warm_ms),
    }


def aggregate(per_query: list[dict[str, Any]]) -> dict[str, Any]:
    subsets: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in per_query:
        subsets["all"].append(row)
        subsets[row["subset"]].append(row)
    block: dict[str, Any] = {}
    for name, rows in subsets.items():
        if not rows:
            continue
        citation_rows = [row for row in rows if row["citation_expected"]]
        source_hits = sum(1 for row in rows if row["source_hit"])
        citation_hits = sum(1 for row in citation_rows if row["citation_hit"])
        source_ranks = [row["source_rank"] for row in rows if row["source_rank"]]
        block[name] = {
            "n": len(rows),
            "source_hit_count": source_hits,
            "source_hit_rate": round(source_hits / len(rows), 4),
            "source_mrr": round(
                statistics.fmean(row["source_reciprocal_rank"] for row in rows), 4
            ),
            "source_rank_mean_when_hit": round(statistics.fmean(source_ranks), 2)
            if source_ranks
            else None,
            "citation_n": len(citation_rows),
            "citation_hit_count": citation_hits,
            "citation_hit_rate": round(citation_hits / len(citation_rows), 4)
            if citation_rows
            else None,
            "citation_mrr": round(
                statistics.fmean(row["citation_reciprocal_rank"] for row in citation_rows),
                4,
            )
            if citation_rows
            else None,
            "cold_latency": latency_stats([row["cold_ms"] for row in rows]),
            "warm_latency": latency_stats([row["warm_ms"] for row in rows]),
        }
    return block


def compare_with_dense(
    dense_rows: list[dict[str, Any]],
    mode_rows: list[dict[str, Any]],
    mode_name: str,
) -> dict[str, Any]:
    index = {row["id"]: row for row in dense_rows}
    improved_source = worsened_source = improved_citation = worsened_citation = 0
    top1_changed: list[dict[str, Any]] = []
    lost_expected: list[dict[str, Any]] = []
    gained_expected: list[dict[str, Any]] = []
    for row in mode_rows:
        base = index[row["id"]]
        base_rank = base["source_rank"] if base["source_rank"] is not None else 10**6
        new_rank = row["source_rank"] if row["source_rank"] is not None else 10**6
        if new_rank < base_rank:
            improved_source += 1
        elif new_rank > base_rank:
            worsened_source += 1
        if row["citation_expected"]:
            base_c = base["citation_rank"] if base["citation_rank"] is not None else 10**6
            new_c = row["citation_rank"] if row["citation_rank"] is not None else 10**6
            if new_c < base_c:
                improved_citation += 1
            elif new_c > base_c:
                worsened_citation += 1
            if base["citation_hit"] and not row["citation_hit"]:
                lost_expected.append({"id": row["id"], "query": row["query"]})
            if row["citation_hit"] and not base["citation_hit"]:
                gained_expected.append({"id": row["id"], "query": row["query"]})
        if row["citations"] and base["citations"] and row["citations"][0] != base["citations"][0]:
            top1_changed.append(
                {
                    "mode": mode_name,
                    "id": row["id"],
                    "subset": row["subset"],
                    "dense_top1": base["citations"][0],
                    "mode_top1": row["citations"][0],
                    "dense_source_rank": base["source_rank"],
                    "mode_source_rank": row["source_rank"],
                }
            )
    return {
        "mode": mode_name,
        "source_rank_improved": improved_source,
        "source_rank_worsened": worsened_source,
        "citation_rank_improved": improved_citation,
        "citation_rank_worsened": worsened_citation,
        "top1_changed_count": len(top1_changed),
        "top1_changed": top1_changed,
        "lost_expected_citation": lost_expected,
        "gained_expected_citation": gained_expected,
    }


def gate_calibration(
    dense_rows: list[dict[str, Any]], negatives: list[dict[str, Any]]
) -> dict[str, Any]:
    in_corpus = [
        {"id": row["id"], "subset": row["subset"], "top_score": row["dense_top_score"]}
        for row in dense_rows
        if row["dense_top_score"] is not None
    ]
    scores = sorted(item["top_score"] for item in in_corpus)
    candidates: list[dict[str, Any]] = []
    for threshold in (0.30, 0.35, 0.40, 0.45, 0.50):
        in_below = [item for item in in_corpus if item["top_score"] < threshold]
        neg_above = [
            item
            for item in negatives
            if item["dense_top_score"] is not None and item["dense_top_score"] >= threshold
        ]
        candidates.append(
            {
                "threshold": threshold,
                "in_corpus_total": len(in_corpus),
                "in_corpus_gated": len(in_below),
                "in_corpus_gated_ids": [item["id"] for item in in_below],
                "negatives_total": len(negatives),
                "negatives_not_gated": len(neg_above),
                "negatives_not_gated_ids": [item["id"] for item in neg_above],
            }
        )
    default = gate_min_score()
    return {
        "default_threshold_env": default,
        "in_corpus": {
            "n": len(in_corpus),
            "min": scores[0] if scores else None,
            "p05": round(percentile(scores, 0.05), 4) if scores else None,
            "p50": round(percentile(scores, 0.50), 4) if scores else None,
            "max": scores[-1] if scores else None,
            "lowest": sorted(in_corpus, key=lambda item: item["top_score"])[:5],
        },
        "negatives": negatives,
        "candidate_thresholds": candidates,
    }


def write_markdown(path: Path, payload: dict[str, Any]) -> None:
    config = payload["config"]
    lines: list[str] = []
    lines.append(f"# Dense vs hybrid retrieval comparison ({payload['version']})")
    lines.append("")
    lines.append(f"Generated: {payload['generated_at']} · run `{payload['run_id']}`")
    lines.append("")
    lines.append("## Setup")
    lines.append("")
    lines.append(
        f"- Corpus: **{config['corpus_chunks']} chunks / {config['corpus_sources']} sources** (current working tree snapshot; "
        "this supersedes the 214-chunk snapshot used by the 2026-12-19 top-k/RAGAS runs)."
    )
    lines.append(
        f"- Embedding: {config['embedding']}; ONNX intra-op threads: `{config['embed_threads']}` "
        f"(auto = clamp(logical_cpus // 4, 1, 8)); query LRU cache size {config['cache_size']}."
    )
    lines.append(
        f"- Queries: {config['query_count']} from `eval/ragas/queries_topk.json` ({config['query_subsets']}) "
        f"+ {config['extra_count']} extra platform-runbook queries; top_k={config['top_k']}; {config['repeats']} warm repeats."
    )
    lines.append(
        "- Each mode: warm-up (excluded) -> cold pass (first time each query is seen, cache miss) -> warm pass (cache hit). "
        "Quality metrics are computed from the warm pass; ranks/citations are identical on cache hits."
    )
    lines.append(
        "- Modes: dense cosine; hybrid RRF (k=60, dense 1.0 / BM25 1.0); hybrid RRF (BM25 weight 0.5); hybrid weighted "
        "(dense cosine + BM25 normalised to the pool max, weights 1.0/1.0)."
    )
    lines.append(f"- Chroma: fresh index at `{config['chroma']['persist_dir']}` (collection `{config['collection']}`).")
    if payload.get("qdrant_available"):
        lines.append(
            f"- Qdrant: fresh index at `{config['qdrant']['persist_dir']}` / `{config['qdrant']['url']}` (collection `{config['collection']}`; deleted after the run)."
        )
    else:
        lines.append(f"- Qdrant: **unavailable**: `{payload.get('qdrant_error')}`.")
    lines.append("")
    lines.append("## 33-query comparison (source hit@5, MRR, agent citation hit@5, latency)")
    lines.append("")
    lines.append(
        "`source_hit@5` / `source_mrr`: expected runbook file in top-5 and its reciprocal rank. "
        "`citation_hit@5` / `citation_mrr`: a runbook section cited by the E2 answer appears in top-5 (16 agent queries only; "
        "the 17 test queries have file-level qrels only). Latency is per `search()` call including query embedding: "
        "`cold` = first time that query is seen (embedding cache miss), `warm` = repeated query (cache hit)."
    )
    lines.append("")
    for backend, block in payload["backends"].items():
        lines.append(f"### {backend}")
        lines.append("")
        lines.append(
            "| mode | subset | n | source hit@5 | source MRR | citation hit@5 | citation MRR | cold mean / p95 ms | warm mean / p95 ms |"
        )
        lines.append("|---|---|---|---|---|---|---|---|---|")
        for mode_name, mode_block in block["results"].items():
            summary = mode_block["summary"]
            for subset in ("all", "test", "agent_e2", "extra"):
                if subset not in summary:
                    continue
                row = summary[subset]
                cit_hit = "n/a" if row["citation_hit_rate"] is None else f"{row['citation_hit_rate']:.3f}"
                cit_mrr = "n/a" if row["citation_mrr"] is None else f"{row['citation_mrr']:.3f}"
                lines.append(
                    f"| {mode_name} | {subset} | {row['n']} | {row['source_hit_rate']:.3f} | {row['source_mrr']:.3f} | "
                    f"{cit_hit} | {cit_mrr} | {row['cold_latency']['mean_ms']:.1f} / {row['cold_latency']['p95_ms']:.1f} | "
                    f"{row['warm_latency']['mean_ms']:.1f} / {row['warm_latency']['p95_ms']:.1f} |"
                )
        lines.append("")
        lines.append("Per-mode cache effect (all 33+6 queries):")
        lines.append("")
        lines.append("| mode | cache hits | cache misses | cold mean ms | warm mean ms | warm p95 ms | speedup cold->warm |")
        lines.append("|---|---|---|---|---|---|---|")
        for mode_name, mode_block in block["results"].items():
            cache = mode_block["cache_stats"]
            cold = mode_block["cold_latency"]["mean_ms"]
            warm = mode_block["warm_latency"]["mean_ms"]
            speedup = round(cold / warm, 2) if warm else None
            lines.append(
                f"| {mode_name} | {cache.get('hits', 0)} | {cache.get('misses', 0)} | {cold:.1f} | {warm:.1f} | "
                f"{mode_block['warm_latency']['p95_ms']:.1f} | {speedup}x |"
            )
        lines.append("")
        lines.append("### Hybrid delta vs dense (33+6 queries)")
        lines.append("")
        lines.append("| mode | source rank improved / worsened | citation rank improved / worsened | top-1 citation changed | expected citation gained / lost |")
        lines.append("|---|---|---|---|---|")
        for mode_name, delta in block["deltas"].items():
            lines.append(
                f"| {mode_name} | {delta['source_rank_improved']} / {delta['source_rank_worsened']} | "
                f"{delta['citation_rank_improved']} / {delta['citation_rank_worsened']} | {delta['top1_changed_count']} | "
                f"{len(delta['gained_expected_citation'])} / {len(delta['lost_expected_citation'])} |"
            )
        lines.append("")
        changed = [
            row
            for mode_name, delta in block["deltas"].items()
            for row in delta["top1_changed"]
        ]
        if changed:
            lines.append("Top-1 citation changes vs dense:")
            lines.append("")
            lines.append("| mode | query id | dense top-1 | mode top-1 | dense source rank | mode source rank |")
            lines.append("|---|---|---|---|---|---|")
            for row in changed:
                lines.append(
                    f"| {row.get('mode', '')} | {row['id']} | {row['dense_top1']} | {row['mode_top1']} | "
                    f"{row['dense_source_rank']} | {row['mode_source_rank']} |"
                )
            lines.append("")
    lines.append("## Evidence-gate calibration (dense top scores)")
    lines.append("")
    calibration = payload["gate_calibration"]
    lines.append(
        f"Default `RAG_GATE_MIN_SCORE` = **{calibration['default_threshold_env']}**. "
        f"In-corpus queries (33+6): min {calibration['in_corpus']['min']}, p05 {calibration['in_corpus']['p05']}, "
        f"p50 {calibration['in_corpus']['p50']}, max {calibration['in_corpus']['max']}."
    )
    lines.append("")
    lines.append("| threshold | in-corpus gated (of 39) | in-corpus gated ids | negatives not gated (of 6) | negatives not gated ids |")
    lines.append("|---|---|---|---|---|")
    for row in calibration["candidate_thresholds"]:
        lines.append(
            f"| {row['threshold']:.2f} | {row['in_corpus_gated']} | {', '.join(row['in_corpus_gated_ids']) or '—'} | "
            f"{row['negatives_not_gated']} | {', '.join(row['negatives_not_gated_ids']) or '—'} |"
        )
    lines.append("")
    lines.append("Negative (out-of-corpus) query scores:")
    lines.append("")
    lines.append("| negative id | query | dense top score | top citation |")
    lines.append("|---|---|---|---|")
    for row in calibration["negatives"]:
        lines.append(
            f"| {row['id']} | {row['query']} | {row['dense_top_score']} | {row['top_citation']} |"
        )
    lines.append("")
    lines.append("## Recommendation")
    lines.append("")
    for line in payload["recommendation_lines"]:
        lines.append(f"- {line}")
    lines.append("")
    lines.append("## Raw artifacts")
    lines.append("")
    lines.append(f"- JSON: `{payload['artifacts']['json']}`")
    lines.append(f"- MD: `{payload['artifacts']['md']}`")
    lines.append("- Query set: `eval/ragas/queries_topk.json` + `EXTRA_QUERIES` in `eval/ragas/run_hybrid_eval.py`")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def recommend(payload: dict[str, Any]) -> list[str]:
    """Rule-based default recommendation from the measured 33-query metrics."""
    lines: list[str] = []
    for backend, block in payload["backends"].items():
        dense = block["results"]["dense"]["summary"]
        for mode_name, mode_block in block["results"].items():
            if mode_name == "dense":
                continue
            summary = mode_block["summary"]["all"]
            base = dense["all"]
            source_ok = summary["source_hit_rate"] >= base["source_hit_rate"]
            cit_ok = (
                summary["citation_hit_rate"] is not None
                and base["citation_hit_rate"] is not None
                and summary["citation_hit_rate"] >= base["citation_hit_rate"]
            )
            mrr_ok = summary["source_mrr"] >= base["source_mrr"] and (
                summary["citation_mrr"] is None
                or base["citation_mrr"] is None
                or summary["citation_mrr"] >= base["citation_mrr"]
            )
            strictly_better = (
                summary["source_mrr"] > base["source_mrr"]
                or (
                    summary["citation_mrr"] is not None
                    and base["citation_mrr"] is not None
                    and summary["citation_mrr"] > base["citation_mrr"]
                )
                or (
                    summary["citation_hit_rate"] is not None
                    and base["citation_hit_rate"] is not None
                    and summary["citation_hit_rate"] > base["citation_hit_rate"]
                )
            )
            hurts = not source_ok or not cit_ok or not mrr_ok
            delta = block["deltas"][mode_name]
            verdict = (
                "HURTS"
                if hurts
                else ("IMPROVES" if strictly_better else "TIE")
            )
            lines.append(
                f"{backend}/{mode_name}: {verdict} vs dense on the 33 queries "
                f"(source hit {summary['source_hit_rate']:.3f} vs {base['source_hit_rate']:.3f}, "
                f"source MRR {summary['source_mrr']:.3f} vs {base['source_mrr']:.3f}, "
                f"citation hit {summary['citation_hit_rate']} vs {base['citation_hit_rate']}, "
                f"citation MRR {summary['citation_mrr']} vs {base['citation_mrr']}; "
                f"top-1 changed {delta['top1_changed_count']}, expected citations gained/lost "
                f"{len(delta['gained_expected_citation'])}/{len(delta['lost_expected_citation'])}; "
                f"warm latency {mode_block['summary']['all']['warm_latency']['mean_ms']:.1f} ms vs "
                f"{dense['all']['warm_latency']['mean_ms']:.1f} ms)."
            )
    lines.append(
        "Default decision: keep **dense** unless a hybrid mode improves the 33-query source/citation hit and MRR "
        "without hurting any of them or adding meaningful latency; see the per-backend verdicts above and the "
        "extra platform-query rows."
    )
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries", default=str(REPO / "eval" / "ragas" / "queries_topk.json"))
    parser.add_argument("--tag", default=VERSION)
    parser.add_argument("--out-json", default=None)
    parser.add_argument("--out-md", default=None)
    parser.add_argument("--work-dir", default=str(REPO / "logs" / "rag-eval" / "hybrid"))
    parser.add_argument("--collection", default="edap_runbooks_hybrid_eval")
    parser.add_argument("--qdrant-url", default=os.getenv("RAG_QDRANT_URL", "http://127.0.0.1:6333"))
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--skip-qdrant", action="store_true")
    parser.add_argument("--skip-chroma", action="store_true")
    args = parser.parse_args()

    tag = args.tag
    out_json = Path(args.out_json or (REPO / "eval" / "results" / f"retrieval-hybrid-{tag}.json"))
    out_md = Path(args.out_md or (REPO / "eval" / "results" / f"retrieval-hybrid-{tag}.md"))
    work_dir = Path(args.work_dir).resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    repo = find_repo_root()

    queries = [query_entry(entry) for entry in json.loads(Path(args.queries).read_text("utf-8"))["queries"]]
    queries.extend(
        query_entry({**entry, "subset": "extra", "expected_citations": []})
        for entry in EXTRA_QUERIES
    )
    subsets: dict[str, int] = defaultdict(int)
    for entry in queries:
        subsets[entry["subset"]] += 1

    embedding = get_embedding_provider()
    config: dict[str, Any] = {
        "version": VERSION,
        "corpus_chunks": None,
        "corpus_sources": None,
        "embedding": getattr(embedding, "name", "unknown"),
        "embed_threads": getattr(embedding, "threads", None),
        "cache_size": getattr(getattr(embedding, "cache", None), "maxsize", None),
        "query_count": len(queries) - len(EXTRA_QUERIES),
        "extra_count": len(EXTRA_QUERIES),
        "query_subsets": dict(subsets),
        "top_k": args.top_k,
        "repeats": args.repeats,
        "collection": args.collection,
        "chroma": {},
        "qdrant": {},
    }

    stores: dict[str, Any] = {}
    qdrant_error: str | None = None
    if not args.skip_chroma:
        chroma_dir = work_dir / "chroma"
        shutil.rmtree(chroma_dir, ignore_errors=True)
        chroma_store = create_store(
            backend="chroma",
            persist_dir=chroma_dir,
            collection=args.collection,
            embedding=embedding,
        )
        manifest = build_index(
            root=repo,
            persist_path=chroma_dir,
            collection=args.collection,
            force=True,
            store=chroma_store,
            backend="chroma",
        )
        stores["chroma"] = chroma_store
        config["chroma"] = {"persist_dir": str(chroma_dir), "count": chroma_store.count(), "manifest": manifest}
        config["corpus_chunks"] = manifest["chunk_count"]
        config["corpus_sources"] = len(manifest["sources"])
        # Freeze the corpus size at the first backend so both see the same snapshot.
    if not args.skip_qdrant:
        qdrant_dir = work_dir / "qdrant"
        shutil.rmtree(qdrant_dir, ignore_errors=True)
        try:
            qdrant_store = create_store(
                backend="qdrant",
                persist_dir=qdrant_dir,
                collection=args.collection,
                embedding=embedding,
                qdrant_url=args.qdrant_url,
            )
            qdrant_store.reset()
            manifest = build_index(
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
            config["qdrant"] = {"persist_dir": str(qdrant_dir), "url": args.qdrant_url, "count": count}
            config["corpus_chunks"] = manifest["chunk_count"]
            config["corpus_sources"] = len(manifest["sources"])
        except Exception as exc:  # noqa: BLE001 - reported honestly
            qdrant_error = f"{type(exc).__name__}: {exc}"
            print(f"[warn] Qdrant unavailable, continuing with Chroma only: {qdrant_error}")

    if not stores:
        raise SystemExit("no vector store available")

    backends: dict[str, Any] = {}
    for backend, dense_store in stores.items():
        print(f"[{backend}] running {len(DEFAULT_MODES)} modes x {len(queries)} queries ...", flush=True)
        mode_blocks: dict[str, Any] = {}
        mode_rows: dict[str, list[dict[str, Any]]] = {}
        for mode in DEFAULT_MODES:
            started = time.perf_counter()
            block = run_mode(
                dense_store,
                mode,
                queries,
                top_k=args.top_k,
                repeats=args.repeats,
            )
            block["summary"] = aggregate(block["per_query"])
            mode_blocks[mode["name"]] = block
            mode_rows[mode["name"]] = block["per_query"]
            elapsed = time.perf_counter() - started
            print(
                f"[{backend}] {mode['name']}: all source_hit={block['summary']['all']['source_hit_rate']:.3f} "
                f"source_mrr={block['summary']['all']['source_mrr']:.3f} "
                f"agent citation_hit={block['summary']['agent_e2']['citation_hit_rate']} "
                f"warm_mean={block['warm_latency']['mean_ms']:.1f}ms ({elapsed:.1f}s)",
                flush=True,
            )
        deltas = {
            name: compare_with_dense(mode_rows["dense"], rows, name)
            for name, rows in mode_rows.items()
            if name != "dense"
        }
        backends[backend] = {
            "results": mode_blocks,
            "deltas": deltas,
            "per_query": mode_rows,
        }

        # Negative / out-of-corpus queries on the dense path (gate calibration).
        negatives: list[dict[str, Any]] = []
        for entry in NEGATIVE_QUERIES:
            results = dense_store.search(entry["query"], top_k=args.top_k)
            top_score = None
            if results:
                top_score = max(
                    result.dense_score if result.dense_score is not None else result.score
                    for result in results
                )
            negatives.append(
                {
                    "id": entry["id"],
                    "query": entry["query"],
                    "dense_top_score": None if top_score is None else round(float(top_score), 4),
                    "top_citation": results[0].citation if results else None,
                    "gate": evidence_gate(results=results, dense_top_score=top_score, query=entry["query"]),
                }
            )
        backends[backend]["negatives"] = negatives

    # Gate calibration from the Chroma dense mode (or first backend).
    first_backend = next(iter(backends))
    dense_rows = backends[first_backend]["per_query"]["dense"]
    calibration = gate_calibration(dense_rows, backends[first_backend]["negatives"])

    payload: dict[str, Any] = {
        "version": VERSION,
        "run_id": f"retrieval-hybrid-{tag}",
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "config": config,
        "qdrant_available": "qdrant" in stores,
        "qdrant_error": qdrant_error,
        "backends": backends,
        "gate_calibration": calibration,
    }
    payload["recommendation_lines"] = recommend(payload)

    out_json.parent.mkdir(parents=True, exist_ok=True)
    payload["artifacts"] = {"json": str(out_json), "md": str(out_md)}
    out_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    write_markdown(out_md, payload)
    print(f"wrote {out_json}")
    print(f"wrote {out_md}")
    for line in payload["recommendation_lines"]:
        print("[rec]", line)

    # Clean up the Qdrant eval collection (Chroma artifacts stay in logs).
    if "qdrant" in stores:
        stores["qdrant"].reset()
        print(f"[cleanup] deleted Qdrant eval collection `{args.collection}`")


if __name__ == "__main__":
    main()
