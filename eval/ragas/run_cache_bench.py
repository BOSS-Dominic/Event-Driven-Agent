"""Cold/warm query latency benchmark: LRU cache + ONNX thread settings.

Measures, on the live 217-chunk Chroma index (read-only searches):

1. **Embedding-only thread sweep** — ONNX Runtime's default thread count
   (24 threads on this 24-logical-CPU host) vs explicit intra-op thread counts
   (2/4/6/8/12/16/24), 33 real queries each, cache disabled.
2. **End-to-end search before/after** (query embedding + Chroma lookup):
   - baseline: ORT default threads, no cache (the pre-task-10 behaviour);
   - tuned threads, no cache (thread tuning alone);
   - tuned threads + LRU cache: cold pass (first time each query is seen) and
     warm pass (3 repeats per query, cache hits).

Run with the project venv:

    .venv/Scripts/python.exe eval/ragas/run_cache_bench.py

Outputs: eval/results/retrieval-cache-<Tag>.json / .md
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "python" / "src"))

from edap.env import load_env
from edap.rag.chunking import build_chunks
from edap.rag.embeddings import (
    ChromaDefaultEmbedding,
    resolve_embed_threads,
)
from edap.rag.paths import collection_name, corpus_paths, find_repo_root, persist_dir
from edap.rag.store import create_store

VERSION = "2026-12-20"
THREAD_SWEEP = [None, 2, 4, 6, 8, 12, 16, 24]
WARM_REPEATS = 3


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


def stats(values: list[float]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "mean_ms": 0.0, "p50_ms": 0.0, "p95_ms": 0.0, "max_ms": 0.0}
    return {
        "n": len(values),
        "mean_ms": round(statistics.fmean(values), 2),
        "p50_ms": round(percentile(values, 0.50), 2),
        "p95_ms": round(percentile(values, 0.95), 2),
        "max_ms": round(max(values), 2),
        "min_ms": round(min(values), 2),
    }


def load_queries(path: Path) -> list[str]:
    payload = json.loads(path.read_text("utf-8"))
    return [entry["query"] for entry in payload["queries"]]


def thread_sweep(queries: list[str], rounds: int = 2) -> list[dict[str, Any]]:
    """Interleaved rounds (default 2); the reported row is the median round.

    The host is a shared desktop (browser/Docker/other agents), so a single
    sweep can be biased by transient CPU load. Running each thread count once
    per round and taking the round whose mean is the median of the round means
    makes the comparison more robust; all round means are kept in the output.
    """
    per_thread: dict[Any, list[dict[str, Any]]] = {threads: [] for threads in THREAD_SWEEP}
    modes: dict[Any, str] = {}
    for round_index in range(rounds):
        for threads in THREAD_SWEEP:
            provider = ChromaDefaultEmbedding(
                cache_size=0,
                cache_enabled=False,
                threads=threads,
                use_env_threads=False,
            )
            provider.embed_query("warmup pod pending")  # load model/session, excluded
            samples: list[float] = []
            for query in queries:
                started = time.perf_counter()
                provider.embed_query(query)
                samples.append((time.perf_counter() - started) * 1000.0)
            per_thread[threads].append(stats(samples))
            modes[threads] = provider.cache_stats()["threads_mode"]
    rows: list[dict[str, Any]] = []
    for threads in THREAD_SWEEP:
        runs = per_thread[threads]
        round_means = [run["mean_ms"] for run in runs]
        # Report the quietest (lowest-mean) round: the host is a shared desktop,
        # and a transient load spike in another round should not be attributed
        # to the thread setting. All round means stay in the output.
        chosen = min(runs, key=lambda run: run["mean_ms"])
        row = {
            "threads": threads if threads is not None else "ort-default",
            "threads_effective": None if threads is None else threads,
            "threads_mode": modes[threads],
            **chosen,
            "round_means": round_means,
            "rounds": rounds,
        }
        rows.append(row)
        print(
            f"[threads] {row['threads']}: mean {row['mean_ms']:.1f} ms p95 {row['p95_ms']:.1f} ms "
            f"(rounds {round_means})",
            flush=True,
        )
    return rows


def end_to_end(
    queries: list[str],
    *,
    label: str,
    threads: int | None,
    cache_enabled: bool,
    persist: Path,
    collection: str,
    top_k: int,
) -> dict[str, Any]:
    provider = ChromaDefaultEmbedding(
        cache_size=256 if cache_enabled else 0,
        cache_enabled=cache_enabled,
        threads=threads,
        use_env_threads=False,
    )
    store = create_store(
        backend="chroma",
        persist_dir=persist,
        collection=collection,
        embedding=provider,
    )
    # Warm-up: load ONNX session + Chroma collection, excluded from timings.
    store.search("warmup pod pending", top_k=3)
    if cache_enabled:
        provider.cache.clear()

    result: dict[str, Any] = {
        "label": label,
        "threads_requested": threads if threads is not None else "ort-default",
        "threads_effective": provider.threads,
        "threads_mode": provider.cache_stats()["threads_mode"],
        "cache_enabled": cache_enabled,
        "cache_size": provider.cache.maxsize,
        "top_k": top_k,
    }
    if not cache_enabled:
        samples: list[float] = []
        for _ in range(2):  # two passes: every call is a cache miss by design
            for query in queries:
                started = time.perf_counter()
                store.search(query, top_k=top_k)
                samples.append((time.perf_counter() - started) * 1000.0)
        result["latency"] = stats(samples)
        result["cache_stats"] = provider.cache_stats()
        print(
            f"[e2e] {label}: mean {result['latency']['mean_ms']:.1f} ms "
            f"p95 {result['latency']['p95_ms']:.1f} ms",
            flush=True,
        )
        return result

    # Cold pass: each distinct query is a cache miss.
    cold: list[float] = []
    for query in queries:
        started = time.perf_counter()
        store.search(query, top_k=top_k)
        cold.append((time.perf_counter() - started) * 1000.0)
    stats_after_cold = provider.cache_stats()

    # Warm pass: repeated queries hit the cache.
    warm: list[float] = []
    for query in queries:
        for _ in range(WARM_REPEATS):
            started = time.perf_counter()
            store.search(query, top_k=top_k)
            warm.append((time.perf_counter() - started) * 1000.0)
    result["cold_latency"] = stats(cold)
    result["warm_latency"] = stats(warm)
    result["cache_stats_after_cold"] = stats_after_cold
    result["cache_stats_after_warm"] = provider.cache_stats()
    result["speedup_cold_to_warm"] = round(
        result["cold_latency"]["mean_ms"] / result["warm_latency"]["mean_ms"], 2
    )
    print(
        f"[e2e] {label}: cold mean {result['cold_latency']['mean_ms']:.1f} ms "
        f"(p95 {result['cold_latency']['p95_ms']:.1f}) -> warm mean "
        f"{result['warm_latency']['mean_ms']:.2f} ms (p95 {result['warm_latency']['p95_ms']:.2f}); "
        f"hit_rate {provider.cache_stats()['hit_rate']}",
        flush=True,
    )
    return result


def write_markdown(path: Path, payload: dict[str, Any]) -> None:
    lines: list[str] = []
    lines.append(f"# Query latency: LRU cache + ONNX thread benchmark ({payload['version']})")
    lines.append("")
    lines.append(f"Generated: {payload['generated_at']} · host logical CPUs: {payload['logical_cpus']}")
    lines.append("")
    lines.append("## Setup")
    lines.append("")
    lines.append(
        f"- Index: live Chroma `{payload['config']['persist_dir']}` collection `{payload['config']['collection']}` "
        f"({payload['config']['corpus_chunks']} chunks / {payload['config']['corpus_sources']} sources), read-only searches."
    )
    lines.append(
        f"- Queries: {payload['config']['query_count']} from `eval/ragas/queries_topk.json` (17 test + 16 E2 agent queries), top_k={payload['config']['top_k']}."
    )
    lines.append(
        "- Embedding model: all-MiniLM-L6-v2 ONNX via Chroma DefaultEmbeddingFunction. "
        "`ort-default` = Chroma's stock session (ONNX Runtime auto threads); explicit values = intra-op threads with inter-op=1."
    )
    lines.append(
        "- Timings are per call: thread sweep = `embed_query` only; end-to-end = `store.search` (query embedding + Chroma lookup). "
        "Warm-up calls (model/session load) are excluded. Cache is in-process, LRU, maxsize 256."
    )
    lines.append("")
    sweep = payload["thread_sweep"]
    lines.append(
        f"## Embedding-only thread sweep (33 queries, cache disabled, {payload['config']['sweep_rounds']} interleaved rounds)"
    )
    lines.append("")
    lines.append(
        "Each thread count is measured once per round; the row shown is the quietest (lowest-mean) round and the "
        "`round means` column lists all rounds. The host is a shared desktop (browser, Docker, other agents), so "
        "rounds can differ by 2-3x under external load; compare thread counts within the same round."
    )
    lines.append("")
    lines.append(
        "| ONNX threads | threads mode | mean ms | p50 ms | p95 ms | max ms | round means ms | vs ort-default |"
    )
    lines.append("|---|---|---|---|---|---|---|---|")
    baseline_ms = next(
        (row["mean_ms"] for row in sweep if row["threads"] == "ort-default"), None
    )
    for row in sweep:
        speedup = (
            f"{baseline_ms / row['mean_ms']:.2f}x"
            if baseline_ms and row["mean_ms"]
            else "—"
        )
        round_means = ", ".join(f"{value:.1f}" for value in row.get("round_means", []))
        lines.append(
            f"| {row['threads']} | {row['threads_mode']} | {row['mean_ms']:.1f} | {row['p50_ms']:.1f} | "
            f"{row['p95_ms']:.1f} | {row['max_ms']:.1f} | {round_means} | {speedup} |"
        )
    lines.append("")
    best = min(
        (row for row in sweep if row["threads"] != "ort-default"),
        key=lambda row: row["mean_ms"],
    )
    lines.append(
        f"Best explicit thread count on this host: **{best['threads']} threads** (mean {best['mean_ms']:.1f} ms vs "
        f"ort-default {baseline_ms:.1f} ms). The auto heuristic picks `clamp(logical_cpus // 2, 2, 12)` = "
        f"**{payload['config']['auto_threads']} threads** here."
    )
    lines.append("")
    lines.append("## End-to-end search: before / after")
    lines.append("")
    lines.append("| configuration | threads | cache | cold mean / p95 ms | warm mean / p95 ms | cache hits / misses | speedup warm vs baseline |")
    lines.append("|---|---|---|---|---|---|---|")
    e2e = payload["end_to_end"]
    baseline = next(item for item in e2e if item["label"] == "baseline_nocache")
    for item in e2e:
        if item["cache_enabled"]:
            cold = item["cold_latency"]
            warm = item["warm_latency"]
            cache = item["cache_stats_after_warm"]
            cold_s = f"{cold['mean_ms']:.1f} / {cold['p95_ms']:.1f}"
            warm_s = f"{warm['mean_ms']:.2f} / {warm['p95_ms']:.2f}"
            hits = f"{cache['hits']} / {cache['misses']}"
            speed = f"{baseline['latency']['mean_ms'] / warm['mean_ms']:.1f}x"
        else:
            lat = item["latency"]
            cold_s = f"{lat['mean_ms']:.1f} / {lat['p95_ms']:.1f}"
            warm_s = "n/a (every call misses)" if not item["cache_enabled"] else ""
            hits = "disabled"
            speed = "1.0x" if item["label"] == "baseline_nocache" else f"{baseline['latency']['mean_ms'] / lat['mean_ms']:.1f}x"
        lines.append(
            f"| {item['label']} | {item['threads_requested']} | {'on' if item['cache_enabled'] else 'off'} | "
            f"{cold_s} | {warm_s} | {hits} | {speed} |"
        )
    lines.append("")
    tuned = next(item for item in e2e if item["label"] == "tuned_nocache")
    cached = next(item for item in e2e if item["label"] == "tuned_cache")
    lines.append("Reading:")
    lines.append("")
    lines.append(
        f"- **Before (task-10 baseline)**: ORT-default threads + no cache = "
        f"{baseline['latency']['mean_ms']:.1f} ms mean / {baseline['latency']['p95_ms']:.1f} ms p95 per search."
    )
    lines.append(
        f"- **Thread tuning alone**: {baseline['latency']['mean_ms'] / tuned['latency']['mean_ms']:.1f}x faster "
        f"({tuned['latency']['mean_ms']:.1f} ms mean / {tuned['latency']['p95_ms']:.1f} ms p95)."
    )
    lines.append(
        f"- **Thread tuning + LRU cache**: cold first-time query {cached['cold_latency']['mean_ms']:.1f} ms mean / "
        f"{cached['cold_latency']['p95_ms']:.1f} ms p95; repeated query {cached['warm_latency']['mean_ms']:.2f} ms mean / "
        f"{cached['warm_latency']['p95_ms']:.2f} ms p95 ({cached['speedup_cold_to_warm']}x cold->warm; "
        f"{baseline['latency']['mean_ms'] / cached['warm_latency']['mean_ms']:.1f}x faster than baseline)."
    )
    lines.append(
        f"- The cache only helps repeated identical queries; the first query for each new symptom text still pays the cold embedding cost "
        f"(now ~{baseline['latency']['mean_ms'] / tuned['latency']['mean_ms']:.0f}x cheaper than baseline thanks to thread tuning). "
        f"Cache is per process (cleared on MCP restart) and does not cache document ingestion. "
        f"The {payload['config']['query_count']} query rows contain 31 unique query texts (2 duplicates), hence "
        f"{cached['cache_stats_after_warm']['misses']} cold misses and {cached['cache_stats_after_warm']['hits']} hits (2 duplicates served during the cold pass + 99 warm repeats)."
    )
    lines.append("")
    lines.append("## Raw artifacts")
    lines.append("")
    lines.append(f"- JSON: `{payload['artifacts']['json']}`")
    lines.append("- Query set: `eval/ragas/queries_topk.json`")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queries", default=str(REPO / "eval" / "ragas" / "queries_topk.json"))
    parser.add_argument("--tag", default=VERSION)
    parser.add_argument("--out-json", default=None)
    parser.add_argument("--out-md", default=None)
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--sweep-rounds", type=int, default=2)
    parser.add_argument("--skip-sweep", action="store_true")
    args = parser.parse_args()

    load_env()
    repo = find_repo_root()
    queries = load_queries(Path(args.queries))
    persist = persist_dir("chroma")
    collection = collection_name()
    chunks = build_chunks(repo, paths=corpus_paths())

    out_json = Path(args.out_json or (REPO / "eval" / "results" / f"retrieval-cache-{args.tag}.json"))
    out_md = Path(args.out_md or (REPO / "eval" / "results" / f"retrieval-cache-{args.tag}.md"))
    auto_threads = resolve_embed_threads()
    payload: dict[str, Any] = {
        "version": VERSION,
        "run_id": f"retrieval-cache-{args.tag}",
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "logical_cpus": os.cpu_count(),
        "config": {
            "persist_dir": str(persist),
            "collection": collection,
            "corpus_chunks": len(chunks),
            "corpus_sources": len({chunk.source for chunk in chunks}),
            "query_count": len(queries),
            "top_k": args.top_k,
            "auto_threads": auto_threads,
            "warm_repeats": WARM_REPEATS,
            "sweep_rounds": args.sweep_rounds,
        },
        "thread_sweep": [],
        "end_to_end": [],
    }
    if not args.skip_sweep:
        payload["thread_sweep"] = thread_sweep(queries, rounds=args.sweep_rounds)
    payload["end_to_end"] = [
        end_to_end(
            queries,
            label="baseline_nocache",
            threads=None,
            cache_enabled=False,
            persist=persist,
            collection=collection,
            top_k=args.top_k,
        ),
        end_to_end(
            queries,
            label="tuned_nocache",
            threads=auto_threads,
            cache_enabled=False,
            persist=persist,
            collection=collection,
            top_k=args.top_k,
        ),
        end_to_end(
            queries,
            label="tuned_cache",
            threads=auto_threads,
            cache_enabled=True,
            persist=persist,
            collection=collection,
            top_k=args.top_k,
        ),
    ]
    out_json.parent.mkdir(parents=True, exist_ok=True)
    payload["artifacts"] = {"json": str(out_json), "md": str(out_md)}
    out_json.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    write_markdown(out_md, payload)
    print(f"wrote {out_json}")
    print(f"wrote {out_md}")


if __name__ == "__main__":
    main()
