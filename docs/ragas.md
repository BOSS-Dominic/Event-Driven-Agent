# RAGAS answer-quality evaluation (real RAGAS, n=24 expansion)

**Status: real RAGAS ran.** This is not an LLM-judge fallback. `ragas==0.4.4`
executed its own metric implementations (`ragas.metrics.collections`) over the
RAG-on E2 answers with DeepSeek `deepseek-chat` as judge. On 2026-12-19/20 the
sample set was expanded from 12 to 24 answers and re-run twice.

Saved runs:

| Run | Tag / directory | Samples | When (UTC) |
|---|---|---|---|
| **n=24 primary** | `eval/results/ragas-2026-12-20/` | 24 (baseline-12 + expansion-12) | 14:24:06–14:25:48Z |
| **n=24 replicate** | `eval/results/ragas-2026-12-20-r2/` | 24 | ~14:26–14:28Z |
| prior n=12 primary | `eval/results/ragas-2026-12-19/` | 12 (baseline-12) | 12:20:06–12:20:57Z |
| prior n=12 replicate | `eval/results/ragas-2026-12-19-r2/` | 12 (baseline-12) | 12:18:42–12:19:39Z |

Every directory contains `results.json` (per-sample values, attempts/errors and
judge reasons), `summary.md`, `judge_config.json` (judge model, metric classes,
prompt instructions + SHA256, versions) and `samples.json`. The n=24 directory
also contains `comparison-vs-n12.{json,md}` (produced by
`eval/ragas/compare_ragas.py`), which is the source for the comparison tables
below.

> **N=24 vs n=12 headline:** `faithfulness` 0.8237 (n=21; 3 judge-truncation
> failures) vs 0.8337 at n=12; `answer_relevancy` 0.6774 vs 0.6724;
> `context_precision` 0.7247 vs 0.7274; `context_recall` **0.8333 vs 0.9167**.
> The recall drop is **not** a new citation regression: it is 3 systematic OOM
> zeros (two of them newly covered `oom-02`/`oom-01` samples) plus the known
> unstable `imagepull-01` judge flip. See [Findings](#findings-and-interpretation).

## Environment and judge

| Item | Value |
|---|---|
| Package | `ragas==0.4.4` (collections API), Python 3.10.11 |
| Venv | isolated `logs/ragas-venv` (created with the base Python 3.10; **project `.venv` untouched**) |
| Judge | `deepseek-chat` at `https://api.deepseek.com/v1`, key read from gitignored `.env` and never printed |
| Judge client | `openai.AsyncOpenAI` via `ragas.llms.llm_factory` (instructor adapter) |
| Decoding | RAGAS 0.4.4 `InstructorModelArgs` defaults: `temperature=0.01`, `top_p=0.1`, `max_tokens=1024` (not overridden) |
| Answer-relevancy embeddings | local ONNX **all-MiniLM-L6-v2** (384-dim, same model as the RAG index), loaded from `.venv` site-packages through a `BaseRagasEmbedding` adapter |
| Versions present | `langchain==1.4.10`, `langchain-core==1.7.7` (same as project venv) |

**Dependency-conflict finding (unchanged):** there is no unsolvable conflict
with langchain 1.4 / Python 3.10 — `pip install ragas` resolved `ragas 0.4.4`
plus `langchain 1.4.10` / `langchain-core 1.7.7`. It lives in an isolated venv
so the live FastMCP environment is not modified. Install used the Tencent PyPI
mirror (`https://mirrors.cloud.tencent.com/pypi/simple`), log
`logs/ragas-install.log`.

**Telemetry blocker (unchanged).** RAGAS posts anonymous usage events to
`t.explodinggradients.com` from inside `agenerate()`, which hangs on this
network. `RAGAS_DO_NOT_TRACK=true` is set by both `eval/ragas/run_ragas.py` and
`scripts/ragas-subset.ps1`; keep it set.

## Samples (24 of the 96 RAG-on E2 tasks)

The first 12 rows are **byte-for-byte the 2026-12-19 baseline selection**, so
`run_ragas.py --limit 12` still reproduces the n=12 subset. The next 12 are the
2026-12-20 expansion. Selection is fixed by design, not filtered on metric
outcomes or citation hit.

- **Baseline 12:** one sample per 12 scenarios (all 8 fault classes), both
  aggregation-on/off RAG-on arms (6/6), rounds 1–2, `incidents[0]` for
  aggregation-off tasks (the harness-scored incident).
- **Expansion 12:** the opposite aggregation arm at round 3 for 8 baseline
  scenarios (`pending-01/02`, `crashloop-01/02`, `oom-01/02`,
  `imagepull-01`, `pvc-01`), plus the 4 scenarios not in the baseline
  (`imagepull-02`, `pvc-02`, `ttft-01`, `http5xx-01`).
- **Combined 24:** all **16/16 E2 scenarios**, **12 agg_on_rag_on + 12
  agg_off_rag_on**, **8 samples each of rounds 1, 2 and 3**, all 12 baseline +
  12 expansion samples have the expected runbook cited (`citation_hit=true`).

| Sample | Group | Fault class | Arm | Round | Contexts (sections+evidence) |
|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | baseline_n12 | pod_pending | agg_on_rag_on | 1 | 12 (4+8) |
| pending-02/agg_off_rag_on/r2 | baseline_n12 | pod_pending | agg_off_rag_on | 2 | 10 (2+8) |
| crashloop-01/agg_on_rag_on/r1 | baseline_n12 | crashloop | agg_on_rag_on | 1 | 8 (3+5) |
| crashloop-02/agg_off_rag_on/r2 | baseline_n12 | crashloop | agg_off_rag_on | 2 | 10 (3+7) |
| oom-01/agg_on_rag_on/r2 | baseline_n12 | oomkilled | agg_on_rag_on | 2 | 9 (2+7) |
| oom-02/agg_off_rag_on/r1 | baseline_n12 | oomkilled | agg_off_rag_on | 1 | 8 (2+6) |
| imagepull-01/agg_on_rag_on/r1 | baseline_n12 | image_pull | agg_on_rag_on | 1 | 11 (4+7) |
| pvc-01/agg_off_rag_on/r1 | baseline_n12 | pvc_pending | agg_off_rag_on | 1 | 9 (3+6) |
| lag-01/agg_on_rag_on/r2 | baseline_n12 | consumer_lag | agg_on_rag_on | 2 | 9 (2+7) |
| lag-02/agg_off_rag_on/r2 | baseline_n12 | consumer_lag | agg_off_rag_on | 2 | 11 (3+8) |
| ttft-02/agg_on_rag_on/r1 | baseline_n12 | ttft_degradation | agg_on_rag_on | 1 | 16 (5+11) |
| http5xx-02/agg_off_rag_on/r1 | baseline_n12 | http_5xx | agg_off_rag_on | 1 | 11 (5+6) |
| pending-01/agg_off_rag_on/r3 | expansion_n12 | pod_pending | agg_off_rag_on | 3 | 10 (4+6) |
| pending-02/agg_on_rag_on/r3 | expansion_n12 | pod_pending | agg_on_rag_on | 3 | 8 (2+6) |
| crashloop-01/agg_off_rag_on/r3 | expansion_n12 | crashloop | agg_off_rag_on | 3 | 9 (3+6) |
| crashloop-02/agg_on_rag_on/r3 | expansion_n12 | crashloop | agg_on_rag_on | 3 | 7 (3+4) |
| oom-01/agg_off_rag_on/r3 | expansion_n12 | oomkilled | agg_off_rag_on | 3 | 14 (4+10) |
| oom-02/agg_on_rag_on/r3 | expansion_n12 | oomkilled | agg_on_rag_on | 3 | 7 (2+5) |
| imagepull-01/agg_off_rag_on/r3 | expansion_n12 | image_pull | agg_off_rag_on | 3 | 10 (4+6) |
| pvc-01/agg_on_rag_on/r3 | expansion_n12 | pvc_pending | agg_on_rag_on | 3 | 10 (3+7) |
| imagepull-02/agg_off_rag_on/r2 | expansion_n12 | image_pull | agg_off_rag_on | 2 | 9 (4+5) |
| pvc-02/agg_on_rag_on/r2 | expansion_n12 | pvc_pending | agg_on_rag_on | 2 | 9 (2+7) |
| ttft-01/agg_off_rag_on/r1 | expansion_n12 | ttft_degradation | agg_off_rag_on | 1 | 11 (3+8) |
| http5xx-01/agg_on_rag_on/r2 | expansion_n12 | http_5xx | agg_on_rag_on | 2 | 10 (4+6) |

**Answer** = the E2 diagnosis `root_cause` + `"Suggested remediation: " +
suggestion`. **User input** = the original alert `annotations.summary` +
`description`, e.g. `"Alert KubePodPendingFault fired: Pod pending-cpu-... is
Pending; namespace=faults pod=pending-cpu-.... Diagnose the root cause of this
incident and recommend remediation."` **Reference** = the scenario
`expected_root_cause` sentence from `scenarios/scenarios.yaml` (the same ground
truth used by the deterministic rubric).

**Contexts** = a reconstruction of what the agent cited, in evidence order:

1. each cited corpus section (`runbooks/...`, `reports/...`,
   `docs/architecture.md`) as the **full Markdown section text** (all chunks of
   that heading path), and
2. each observed evidence item the diagnosis quoted (Kubernetes
   describe/logs/events, Prometheus query results, capacity calculation).

**Caveat (unchanged): raw top-k retrieval payloads were not persisted during
E2**, so the exact `search_runbook` top-k chunks the agent saw are unknown;
contexts are *cited* sections + evidence, and the exact search queries are
recorded per sample. Raw top-k retrieval traces now exist for MCP calls after
2026-12-19 14:20Z (`logs/retrieval/retrieval-trace.jsonl`, see
[rag.md](rag.md#retrieval-trace)), so future runs can use exact top-k contexts.

**Corpus snapshot:** the prior n=12 runs were built against the **214-chunk**
corpus snapshot. The n=24 runs resolve citations against the **217-chunk
snapshot** (`docs/architecture.md` +7/−4 chunks from the OTel commit `0e8cbb5`);
the 24 answers themselves are unchanged archived E2 answers. After the n=24
runs, three new operations runbooks (`slo-runbook.md`, `paging.md`,
`paging-drill.md`) grew the corpus to **287 chunks / 22 sources** and the live
index was rebuilt to 287; no E2 answer cites those files, so the n=24 contexts
are unchanged by that later addition (the n=24 artifacts were not re-run on 287
— the run finished before those files appeared at 14:55–14:56Z).

## RAGAS metrics

All four use the real `ragas.metrics.collections` implementations; the runner
calls each metric's `ascore()` (RAGAS 0.4.4's async single-sample API) per
sample and records `value` and `to_dict()`.

| Reported name | RAGAS class (0.4.4) | Fields | Prompts (instructions in `judge_config.json`) |
|---|---|---|---|
| faithfulness | `Faithfulness` | user_input, response, retrieved_contexts | `StatementGeneratorPrompt`, `NLIStatementPrompt` |
| answer_relevancy | `AnswerRelevancy` (strictness=3, embeddings) | user_input, response | `AnswerRelevancePrompt` |
| context_precision | `ContextPrecisionWithReference` (`context_precision_with_reference`) | user_input, reference, retrieved_contexts | `ContextPrecisionPrompt` |
| context_recall | `ContextRecall` | user_input, retrieved_contexts, reference | `ContextRecallPrompt` |

Prompt instructions, example counts and hashes are saved in `judge_config.json`.

## Results

### Aggregate (mean / median / min / max; `n` per metric)

| Metric | **n=24 primary** | **n=24 r2** | baseline-12 (primary) | expansion-12 (primary) | prior n=12 (2026-12-19) | prior n=12 r2 |
|---|---|---|---|---|---|---|
| faithfulness | **0.8237** / 0.8333 / 0.4167 / 1.0000 — **n=21** | **0.7908** / 0.8333 / 0.4000 / 1.0000 — **n=23** | 0.8602 (n=12) | 0.7750 (n=9) | 0.8337 (n=12) | 0.8204 (n=12) |
| answer_relevancy | **0.6774** / 0.7257 / 0.4170 / 0.8183 | **0.6663** / 0.7264 / 0.3876 / 0.8211 | 0.6817 | 0.6731 | 0.6724 | 0.6738 |
| context_precision | **0.7247** / 0.7537 / 0.3826 / 1.0000 | **0.7248** / 0.7429 / 0.3826 / 1.0000 | 0.7141 | 0.7352 | 0.7274 | 0.6700 |
| context_recall | **0.8333** / 1.0000 / 0.0000 / 1.0000 | **0.8333** / 1.0000 / 0.0000 / 1.0000 | 0.8333 | 0.8333 | 0.9167 | 0.9167 |

### Metric-call failures and `context_recall = 0` samples

| Run | Failed calls (sample / metric / error) | `context_recall = 0` samples |
|---|---|---|
| n=24 primary | 3 × `IncompleteOutputException: The output is incomplete due to a max_tokens length limit.` — `crashloop-01/agg_off_rag_on/r3`, `oom-01/agg_off_rag_on/r3`, `http5xx-01/agg_on_rag_on/r2` (faithfulness; 3 attempts each) | `oom-02/agg_off/r1`, `imagepull-01/agg_on/r1`, `oom-01/agg_off/r3`, `oom-02/agg_on/r3` |
| n=24 r2 | 1 × same error — `oom-01/agg_off_rag_on/r3` (faithfulness; 3 attempts) | `oom-02/agg_off/r1`, `oom-01/agg_off/r3`, `oom-02/agg_on/r3`, `imagepull-01/agg_off/r3` |
| baseline-12 primary | none | `oom-02/agg_off/r1`, `imagepull-01/agg_on/r1` |
| expansion-12 primary | 3 (the three above) | `oom-01/agg_off/r3`, `oom-02/agg_on/r3` |
| prior n=12 / r2 | none | `oom-02/agg_off/r1` only |

So primary has **93/96 metric values** (24×4) and r2 **95/96**; all
`answer_relevancy`/`context_precision`/`context_recall` calls succeeded in both
runs. The failures are RAGAS's judgement of long responses exceeding the
`max_tokens=1024` judge output limit after 3 retries — they are **missing
values, not zeros**, and are excluded from the means above; no error was
silently converted to 0.

### Paired comparison on the 12 baseline samples, and replicate stability

New run vs 2026-12-19 primary (same answers, same judge config; deltas are
judge variance + the 214→217 corpus reconstruction change):

| Metric | n paired | mean delta | median delta | min / max delta | mean abs delta | better / worse / same (±0.01) |
|---|---|---|---|---|---|---|
| faithfulness | 12 | +0.0266 | 0.0 | −0.1143 / +0.2727 | 0.0456 | 3 / 1 / 8 |
| answer_relevancy | 12 | +0.0094 | 0.0 | −0.0284 / +0.1144 | 0.0174 | 3 / 2 / 7 |
| context_precision | 12 | −0.0133 | 0.0 | −0.1256 / +0.0333 | 0.0189 | 1 / 2 / 9 |
| context_recall | 12 | −0.0833 | 0.0 | **−1.0** / 0.0 | 0.0833 | 0 / 1 / 11 |

Primary vs r2 (24 samples, back-to-back, same config):

| Metric | n paired | mean delta | median | min / max | mean abs delta | better / worse / same |
|---|---|---|---|---|---|---|
| faithfulness | 21 | +0.0268 | 0.0 | −0.0833 / +0.2727 | 0.0348 | 3 / 1 / 17 |
| answer_relevancy | 24 | +0.0111 | 0.0 | −0.0439 / +0.1527 | 0.0172 | 5 / 2 / 17 |
| context_precision | 24 | −0.0001 | 0.0 | −0.3613 / +0.3500 | 0.0607 | 4 / 4 / 16 |
| context_recall | 24 | 0.0 | 0.0 | −1.0 / +1.0 | 0.0833 | 1 / 1 / 22 |

n=24 is more stable than n=12 on answer relevancy and precision; recall still
moves by one whole sample when `imagepull-01` flips.

### Per-sample — primary n=24 (`eval/results/ragas-2026-12-20`)

| Sample | Group | faithfulness | answer_relevancy | context_precision | context_recall |
|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | baseline | 0.8333 | 0.7820 | 0.6441 | 1.0000 |
| pending-02/agg_off_rag_on/r2 | baseline | 0.9091 | 0.7288 | 0.5903 | 1.0000 |
| crashloop-01/agg_on_rag_on/r1 | baseline | 0.6000 | 0.7225 | 0.4833 | 1.0000 |
| crashloop-02/agg_off_rag_on/r2 | baseline | 1.0000 | 0.7694 | 0.5152 | 1.0000 |
| oom-01/agg_on_rag_on/r2 | baseline | 0.6429 | 0.7583 | 0.9526 | 1.0000 |
| oom-02/agg_off_rag_on/r1 | baseline | 0.7692 | 0.7921 | 0.9762 | **0.0000** |
| imagepull-01/agg_on_rag_on/r1 | baseline | 0.7500 | 0.7891 | 0.7878 | **0.0000** |
| pvc-01/agg_off_rag_on/r1 | baseline | 1.0000 | 0.5830 | 0.9094 | 1.0000 |
| lag-01/agg_on_rag_on/r2 | baseline | 1.0000 | 0.6030 | 1.0000 | 1.0000 |
| lag-02/agg_off_rag_on/r2 | baseline | 0.8182 | 0.6773 | 0.6114 | 1.0000 |
| ttft-02/agg_on_rag_on/r1 | baseline | 1.0000 | 0.5578 | 0.3883 | 1.0000 |
| http5xx-02/agg_off_rag_on/r1 | baseline | 1.0000 | 0.4170 | 0.7108 | 1.0000 |
| pending-01/agg_off_rag_on/r3 | expansion | 1.0000 | 0.8183 | 0.8917 | 1.0000 |
| pending-02/agg_on_rag_on/r3 | expansion | 0.6667 | 0.7288 | 0.5317 | 1.0000 |
| crashloop-01/agg_off_rag_on/r3 | expansion | ERR | 0.5973 | 0.8955 | 1.0000 |
| crashloop-02/agg_on_rag_on/r3 | expansion | 0.8889 | 0.5930 | 0.7929 | 1.0000 |
| oom-01/agg_off_rag_on/r3 | expansion | ERR | 0.7572 | 0.8558 | **0.0000** |
| oom-02/agg_on_rag_on/r3 | expansion | 0.6364 | 0.7879 | 0.8542 | **0.0000** |
| imagepull-01/agg_off_rag_on/r3 | expansion | 0.7500 | 0.7897 | 0.8153 | 1.0000 |
| pvc-01/agg_on_rag_on/r3 | expansion | 0.9167 | 0.6200 | 0.7714 | 1.0000 |
| imagepull-02/agg_off_rag_on/r2 | expansion | 1.0000 | 0.7907 | 0.7361 | 1.0000 |
| pvc-02/agg_on_rag_on/r2 | expansion | 0.7000 | 0.6702 | 0.6681 | 1.0000 |
| ttft-01/agg_off_rag_on/r1 | expansion | 0.4167 | 0.4827 | 0.3826 | 1.0000 |
| http5xx-01/agg_on_rag_on/r2 | expansion | ERR | 0.4415 | 0.6272 | 1.0000 |

`ERR` = `IncompleteOutputException` after 3 attempts (missing value, not zero).
Replicate values and all retry metadata are in `ragas-2026-12-20-r2/results.json`.

### Breakdown of the 24 samples (primary)

| Group | n | faithfulness mean | answer_relevancy mean | context_precision mean | context_recall mean |
|---|---|---|---|---|---|
| consumer_lag | 2 | 0.9091 | 0.6402 | 0.8057 | 1.0000 |
| crashloop | 4 | 0.8296 | 0.6706 | 0.6717 | 1.0000 |
| http_5xx | 2 | 1.0000 | 0.4293 | 0.6690 | 1.0000 |
| image_pull | 3 | 0.8333 | 0.7898 | 0.7797 | 0.6667 |
| oomkilled | 4 | 0.6828 | 0.7739 | 0.9097 | **0.2500** |
| pod_pending | 4 | 0.8523 | 0.7645 | 0.6645 | 1.0000 |
| pvc_pending | 3 | 0.8722 | 0.6244 | 0.7829 | 1.0000 |
| ttft_degradation | 2 | 0.7083 | 0.5203 | 0.3855 | 1.0000 |
| agg_off_rag_on | 12 | 0.8663 | 0.6836 | 0.7408 | 0.8333 |
| agg_on_rag_on | 12 | 0.7850 | 0.6712 | 0.7085 | 0.8333 |
| round 1 | 8 | 0.7962 | 0.6408 | 0.6603 | 0.7500 |
| round 2 | 8 | 0.8672 | 0.6799 | 0.7126 | 1.0000 |
| round 3 | 8 | 0.8098 | 0.7115 | 0.8011 | 0.7500 |

(`faithfulness` means per group use only the samples with a value; e.g. round 3
has n=6 of 8, oomkilled n=3 of 4.)

## Findings and interpretation

1. **Faithfulness is similar at n=24 and n=12, within judge variance, and
   limited by judge output truncation.** Primary 0.8237 (n=21) vs 0.8337
   (n=12); replicate 0.7908 (n=23). Three primary calls and one replicate call
   failed with `IncompleteOutputException` (`max_tokens=1024`) — the RAGAS
   judge's structured output was truncated, not the agent's answer. The failures
   are missing values, not zeros: 93/96 and 95/96 values succeeded. `oom-01/r3`
   failed both runs; `crashloop-01/r3` and `http5xx-01/r2` failed only in the
   primary. The expansion group (0.775, n=9) is lower than the baseline subset
   (0.860, n=12) partly because it includes the low-faithfulness `ttft-01`
   (0.4167) and `oom-02/r3` (0.6364) answers and 3 of the 4 judge failures.
   Raising the judge `max_tokens` is the obvious future fix; it was not changed
   mid-comparison because that would make n=24 non-comparable with n=12.

2. **Answer relevancy and context precision are stable across n=12 → n=24 and
   across runs.** Relevancy 0.672/0.674 (prior) → 0.677/0.666 (n=24);
   precision 0.727/0.670 → 0.725/0.725. Answer relevancy remains the weakest
   metric and should not be read as correctness: E2 RAG-on root-cause accuracy
   was 100%, yet detail-heavy structured answers with remediation score lower
   (lowest: `http5xx-02` 0.4170, `http5xx-01` 0.4415, `ttft-01` 0.4827). The
   user input is a short alert summary; the judge generates questions from the
   verbose answer.

3. **Context recall is 0.8333 in both n=24 runs (20/24 = 1.0) — the drop from
   n=12's 0.9167 is explained by four zero samples, not a broad regression.**
   - **Systematic, OOM citations (3 zeros in both runs):**
     `oom-02/agg_off/r1` (baseline), `oom-02/agg_on/r3` (expansion) and
     `oom-01/agg_off/r3` (expansion).
     - `oom-02` samples cite only `Symptoms and alerts` + `Evidence checklist`;
       they do **not** cite `Variant B: memory growth under load`, so the
       reference claim "Container memory grows over time under load until it
       hits the limit" is not attributable to the cited contexts. This is the
       same citation-coverage gap reported for n=12 (`oom-02`, 0.0 in every
       observed run). Recommended agent fix: cite the variant section for
       memory-growth cases.
     - `oom-01/agg_off/r3` does cite `Variant B` *and* `Variant A: memory limit
       too low` + its Resolution, and its root cause correctly says the 64 MiB
       limit is too low / the container is killed at startup with a ~316–336 KiB
       working set. The reference for `oom-01` is the generic "The container
       exceeds its memory limit and is killed by the kernel (OOMKilled, exit
       code 137)", which the cited contexts **contradict** (the working set
       never approached the limit). RAGAS therefore scores recall 0.0 even
       though the citation coverage is arguably better than `oom-02`'s. This is
       a **reference-vs-context semantic mismatch for the limit-too-low
       variant**, flagged for scenario/reference review rather than silently
       changed; it is not a retrieval failure. `oom-01/agg_on/r2` (baseline)
       scores 1.0, so the mismatch is sample-specific.
   - **Unstable, image-pull (1 zero per run):** `imagepull-01/agg_on/r1` was
     0.0 in the primary and 1.0 in r2; `imagepull-01/agg_off/r3` was 1.0 in the
     primary and 0.0 in r2. This sample was already known to flip
     (1.0/1.0/0.0 across repeats in the n=12 work) because the captured live
     evidence is contaminated (registry egress was blocked, so `connection
     refused` Variant-B symptoms appear on a bad-tag Variant-A scenario) and the
     answer cites both variants. Each run has exactly one image-pull zero, so
     the run-level recall is 0.8333 in both; treat the per-sample value as
     unstable.
   - Consequence for the n=12 comparison: the baseline-12 subset's recall is
     0.8333 in the new run vs 0.9167 in the prior run **solely** because
     `imagepull-01/agg_on/r1` flipped from 1.0 to 0.0; `oom-02/r1` was already
     0.0. The `-1.0` min delta in the paired table is that one flip.

4. **`ttft-01` is the lowest-quality expansion answer.** Faithfulness 0.4167,
   answer relevancy 0.4827 and context precision 0.3826 (recall 1.0). It cites
   Variant A + Evidence checklist + the vLLM benchmark report; the answer
   restates benchmark/capacity detail (0.125 s at concurrency 32, 46 QPS) that
   the judge did not fully attribute to the cited contexts, and its contexts
   are broad. `ttft-02` (baseline) shows the same pattern (precision 0.3883).
   TTFT answers are the weakest context-precision class (mean 0.3855).

5. **Breakdowns:** oomkilled recall 0.2500 (only 1 of 4 samples = 1.0) is the
   dominant structural issue; image_pull 0.6667 reflects the imagepull-01
   instability; all other classes have recall 1.0. Arm means are close
   (agg_off 0.8663 vs agg_on 0.7850 faithfulness; precision 0.741 vs 0.709;
   recall identical 0.8333), so the expansion's arm balance does not drive a
   systematic difference. Round 3 has the highest precision (0.8011) and the
   same recall (0.7500, i.e. 6/8 because both OOM zeros are in r3).

6. **Bottom line vs n=12.** The n=24 expansion does not overturn the n=12
   conclusions: grounding is mostly good (faithfulness ~0.79–0.82 with judge
   truncation limits), precision ~0.72, relevancy ~0.67 (metric artefact on
   verbose answers), and recall is limited by citation coverage on memory-growth
   OOM cases plus one unstable image-pull sample. It adds coverage of all 16
   scenarios, both arms and all three rounds, and surfaces the `oom-01/r3`
   reference mismatch and the `ttft-01` weakness.

## Verified vs not verified

- **Verified:** real `ragas==0.4.4` imported and all four metrics executed with
  real DeepSeek judge calls; 24 samples × 4 metrics = 96 calls per run, with
  93/96 (primary) and 95/96 (replicate) values and explicit failure records for
  the rest; sample selection/coverage/citation-hit verified; prompt instructions
  and versions saved; two versioned n=24 runs plus the n=12 baseline/replicate
  on disk; comparison and per-group statistics computed from the saved JSON.
- **Not verified / not claimed:** human review or inter-annotator agreement;
  the legacy `ragas.evaluate` / `Dataset` batch export (we used the 0.4.4 async
  per-metric API, the same metric implementations); any judge other than
  `deepseek-chat`; raw top-k retrieval contexts for E2 (not persisted at the
  time; the new retrieval trace only covers MCP calls after 2026-12-19 14:20Z);
  negative samples; the other 72 RAG-on tasks; a run with a raised judge
  `max_tokens`.

## Limitations

- n=24, one judge model, one reference sentence per scenario, no confidence
  intervals; 3 (primary) / 1 (replicate) faithfulness values missing due to
  judge output truncation at `max_tokens=1024`; context precision/recall depend
  on judge claim extraction and move by whole samples when a sample flips.
- Contexts are reconstructed from cited sections + evidence, not the exact top-k
  chunks the agent saw; evidence items are included, so precision partly
  reflects "all quoted observations" rather than "retrieved documents only".
- Answer relevancy uses MiniLM embeddings (DeepSeek has no embeddings
  endpoint), not the judge model's embeddings; values are not comparable to
  OpenAI-based RAGAS leaderboards.
- `imagepull-01` evidence is contaminated and its recall flips between runs;
  `oom-01/r3` shows a reference-vs-evidence mismatch for a limit-too-low case;
  `oom-02` shows a real citation-coverage gap. These are reported, not papered
  over.
- The n=12 baseline used the 214-chunk corpus snapshot; n=24 resolves citations
  against the current 217-chunk corpus. The answers are unchanged E2 answers.
- RAGAS 0.4.4's collections API differs from the older `ragas.metrics`
  `evaluate(...)` path; prompt text and metric names are recorded in
  `judge_config.json` for reproducibility.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# 1) rebuild the 24 samples + 33-query set (project venv, reads E2 artifacts + current corpus)
.venv\Scripts\python.exe eval\ragas\build_dataset.py
# 2) install ragas into the isolated venv (only needed once; Tencent mirror)
./scripts/ragas-subset.ps1 -Bootstrap
# 3) real RAGAS n=24 runs (RAGAS_DO_NOT_TRACK=true is set by the wrapper)
./scripts/ragas-subset.ps1 -Tag 2026-12-20
./scripts/ragas-subset.ps1 -Tag 2026-12-20-r2
# 4) compare n=24 vs n=12 (baseline-12 subset, replicate stability, breakdowns)
.venv\Scripts\python.exe eval\ragas\compare_ragas.py
# optional: reproduce the original n=12 subset from the first 12 samples
logs\ragas-venv\Scripts\python.exe eval\ragas\run_ragas.py --limit 12 --tag 2026-12-20-n12
```

`eval/ragas/run_ragas.py` accepts `--samples`, `--limit N`, `--metrics`,
`--concurrency`, `--model`, `--base-url`, `--chroma-site-packages`,
`--out-dir`, `--retries`, `--timeout`. The wrapper tees to
`logs/ragas-subset-<tag>.log`. `RAGAS_DO_NOT_TRACK=true` must stay set on this
network.

## Files

- `eval/ragas/build_dataset.py` — 33-query set + 24-sample RAGAS sample builder
- `eval/ragas/run_ragas.py` — real RAGAS runner (isolated venv)
- `eval/ragas/compare_ragas.py` — n=24 vs n=12 / replicate / breakdown comparison
- `eval/ragas/queries_topk.json`, `eval/ragas/samples.json` — generated inputs
- `eval/ragas/run_topk_parity.py`, `eval/ragas/run_hybrid_eval.py`,
  `eval/ragas/run_cache_bench.py` — retrieval evaluations (see [rag.md](rag.md))
- `eval/results/ragas-2026-12-20/` — **n=24 primary** (`results.json`,
  `summary.md`, `samples.json`, `judge_config.json`, `comparison-vs-n12.{md,json}`)
- `eval/results/ragas-2026-12-20-r2/` — n=24 replicate
- `eval/results/ragas-2026-12-19/`, `eval/results/ragas-2026-12-19-r2/` — prior n=12
- `scripts/ragas-subset.ps1` — bootstrap/run wrapper
- `logs/ragas-*`, `logs/ragas-venv/` — gitignored logs and venv
