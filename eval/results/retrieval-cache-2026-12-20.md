# Query latency: LRU cache + ONNX thread benchmark (2026-12-20)

Generated: 2026-12-19T14:48:07.391140Z · host logical CPUs: 24

## Setup

- Index: live Chroma `I:\DATA\学习\个人项目\event-driven-agent\.edap\rag\chroma` collection `edap_runbooks` (247 chunks / 20 sources), read-only searches.
- Queries: 33 from `eval/ragas/queries_topk.json` (17 test + 16 E2 agent queries), top_k=5.
- Embedding model: all-MiniLM-L6-v2 ONNX via Chroma DefaultEmbeddingFunction. `ort-default` = Chroma's stock session (ONNX Runtime auto threads); explicit values = intra-op threads with inter-op=1.
- Timings are per call: thread sweep = `embed_query` only; end-to-end = `store.search` (query embedding + Chroma lookup). Warm-up calls (model/session load) are excluded. Cache is in-process, LRU, maxsize 256.

## Embedding-only thread sweep (33 queries, cache disabled, 2 interleaved rounds)

Each thread count is measured once per round; the row shown is the round whose mean is the median across rounds (`round means` column lists all rounds). The host is a shared desktop, so interleaving reduces bias from transient load.

| ONNX threads | threads mode | mean ms | p50 ms | p95 ms | max ms | round means ms | vs ort-default |
|---|---|---|---|---|---|---|---|
| ort-default | ort-default | 804.2 | 778.9 | 1241.1 | 1438.5 | 804.2, 509.5 | 1.00x |
| 2 | explicit | 90.9 | 90.2 | 105.8 | 123.5 | 90.9, 78.3 | 8.85x |
| 4 | explicit | 41.4 | 41.3 | 42.5 | 43.0 | 50.9, 41.4 | 19.44x |
| 6 | explicit | 42.0 | 40.6 | 62.1 | 63.9 | 42.0, 28.8 | 19.15x |
| 8 | explicit | 35.7 | 31.6 | 63.7 | 99.0 | 35.7, 23.4 | 22.51x |
| 12 | explicit | 51.4 | 53.8 | 91.3 | 122.6 | 51.4, 18.0 | 15.63x |
| 16 | explicit | 39.2 | 36.2 | 57.3 | 71.5 | 39.2, 33.0 | 20.52x |
| 24 | explicit | 129.8 | 127.1 | 177.0 | 191.5 | 153.8, 129.8 | 6.19x |

Best explicit thread count on this host: **8 threads** (mean 35.7 ms vs ort-default 804.2 ms). The auto heuristic picks `clamp(logical_cpus // 2, 2, 12)` = **12 threads** here.

## End-to-end search: before / after

| configuration | threads | cache | cold mean / p95 ms | warm mean / p95 ms | cache hits / misses | speedup warm vs baseline |
|---|---|---|---|---|---|---|
| baseline_nocache | ort-default | off | 668.2 / 836.0 | n/a (every call misses) | disabled | 1.0x |
| tuned_nocache | 12 | off | 54.5 / 89.6 | n/a (every call misses) | disabled | 12.3x |
| tuned_cache | 12 | on | 56.8 / 110.1 | 3.29 / 6.06 | 101 / 31 | 203.1x |

Reading:

- **Before (task-10 baseline)**: ORT-default threads + no cache = 668.2 ms mean / 836.0 ms p95 per search.
- **Thread tuning alone**: 12.3x faster (54.5 ms mean / 89.6 ms p95).
- **Thread tuning + LRU cache**: cold first-time query 56.8 ms mean / 110.1 ms p95; repeated query 3.29 ms mean / 6.06 ms p95 (17.27x cold->warm; 203.1x faster than baseline).
- The cache only helps repeated identical queries; the first query for each new symptom text still pays the cold embedding cost (now ~12x cheaper than baseline thanks to thread tuning). Cache is per process (cleared on MCP restart) and does not cache document ingestion. The 33 query rows contain 31 unique query texts (2 duplicates), hence 31 cold misses and 101 hits (2 duplicates served during the cold pass + 99 warm repeats).

## Raw artifacts

- JSON: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\retrieval-cache-2026-12-20.json`
- Query set: `eval/ragas/queries_topk.json`

## Host-load note (post-run annotation)

This saved run used 2 interleaved rounds. Round 1 coincided with external load
on the shared desktop (ORT-default 804.2 ms mean; browser/Docker/other agents),
round 2 was quiet. The table above reports the round closest to the median
under the original 2-round selection; the raw `round_means` in the JSON show
both. Quiet-round (round 2) means from the same JSON: ORT-default **509.5 ms**,
2 threads **78.3**, 4 **41.4**, 6 **28.8**, 8 **23.4**, 12 **18.0**, 16 **33.0**,
24 **129.9 ms** — i.e. 12 threads is ~28x faster than the ORT default and 16/24
threads oversubscribe again. The end-to-end numbers above were also measured
during the loaded round (baseline 668.2, tuned 54.5, cold 56.8, warm 3.29 ms);
the quiet run earlier the same afternoon measured baseline 506.8, tuned 29.9,
cold 21.2, warm 1.77 ms. Both runs agree on the conclusion: thread tuning alone
gives ~12-17x, the cache takes repeated queries to ~1.6-3.3 ms (~200-290x vs
baseline). `eval/ragas/run_cache_bench.py` now selects the quietest round for
future runs.

