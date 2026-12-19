# RAGAS answer-quality subset (Tier 2)

**Status: real RAGAS ran.** This is not an LLM-judge fallback. `ragas==0.4.4`
executed its own metric implementations (`ragas.metrics.collections`) over 12
RAG-on E2 answers with DeepSeek `deepseek-chat` as judge, on 2026-12-19.

Saved runs:

- `eval/results/ragas-2026-12-19/` — primary run (`run_id=ragas-subset-2026-12-19`, 12:20:06–12:20:57Z)
- `eval/results/ragas-2026-12-19-r2/` — replicate run (`run_id=ragas-subset-2026-12-19-r2`, 12:18:42–12:19:39Z)

Both contain `results.json` (per-sample values), `summary.md`, `judge_config.json`
(judge model, metric classes, prompt instructions + SHA256) and `samples.json`.

## Environment and judge

| Item | Value |
|---|---|
| Package | `ragas==0.4.4` (collections API), Python 3.10.11 |
| Venv | isolated `logs/ragas-venv` (created with the base Python 3.10; **project `.venv` untouched**) |
| Judge | `deepseek-chat` at `https://api.deepseek.com/v1`, key read from gitignored `.env` and never printed |
| Judge client | `openai.AsyncOpenAI` via `ragas.llms.llm_factory` (instructor adapter), `openai==3.74.1`, `instructor==1.18.0` |
| Decoding | RAGAS 0.4.4 `InstructorModelArgs` defaults: `temperature=0.01`, `top_p=0.1`, `max_tokens=1024` (not overridden) |
| Answer-relevancy embeddings | local ONNX **all-MiniLM-L6-v2** (384-dim, same model as the RAG index), loaded from `.venv` site-packages through a modern `BaseRagasEmbedding` adapter |
| Versions present | `langchain==1.4.10`, `langchain-core==1.7.7` (same as the project venv) |

**Dependency-conflict finding:** there is no unsolvable conflict with
langchain 1.4 / Python 3.10 — `pip install ragas` resolved `ragas 0.4.4` plus
`langchain 1.4.10` / `langchain-core 1.7.7` (identical to the project pins,
plus `datasets`, `pandas`, `scipy`, `instructor`, etc.). It was installed in an
isolated venv rather than `.venv` so the live FastMCP environment is not
modified and the RAGAS dependency tree stays separate. Install used the Tencent
PyPI mirror (`--index-url https://mirrors.cloud.tencent.com/pypi/simple`), the
one that worked on this network; log `logs/ragas-install.log`.

**Blocker found and fixed (telemetry).** RAGAS posts anonymous usage events to
`t.explodinggradients.com` from inside `agenerate()`. On this network that POST
hung (py-spy stack: `ragas/_analytics.py:233` → `requests.post` →
`create_connection`), leaving four LLM calls stuck. `RAGAS_DO_NOT_TRACK=true`
is now set by both `eval/ragas/run_ragas.py` and `scripts/ragas-subset.ps1`.

## Samples (12 of the 96 RAG-on E2 tasks)

Selection rule: all 8 fault classes; both RAG-on aggregation arms
(`agg_on_rag_on`, `agg_off_rag_on`); rounds 1–2; `incidents[0]` for
aggregation-off tasks (the harness-scored incident); all 12 have
`citation_hit=true` (expected runbook path cited). Full text in
`eval/ragas/samples.json` (rebuilt identically on the 214-chunk snapshot;
contexts are stored verbatim in the artifacts).

| Sample | Fault class | Arm | Round | Incident (short) | Contexts (sections+evidence) |
|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | pod_pending | agg_on_rag_on | 1 | `d49143e5` | 12 (4+8) |
| pending-02/agg_off_rag_on/r2 | pod_pending | agg_off_rag_on | 2 | `3e429790` | 10 (2+8) |
| crashloop-01/agg_on_rag_on/r1 | crashloop | agg_on_rag_on | 1 | `8ab48778` | 8 (3+5) |
| crashloop-02/agg_off_rag_on/r2 | crashloop | agg_off_rag_on | 2 | `2175e328` | 10 (3+7) |
| oom-01/agg_on_rag_on/r2 | oomkilled | agg_on_rag_on | 2 | `a72c43c3` | 9 (2+7) |
| oom-02/agg_off_rag_on/r1 | oomkilled | agg_off_rag_on | 1 | `4024a6a9` | 8 (2+6) |
| imagepull-01/agg_on_rag_on/r1 | image_pull | agg_on_rag_on | 1 | `557e8650` | 11 (4+7) |
| pvc-01/agg_off_rag_on/r1 | pvc_pending | agg_off_rag_on | 1 | `b8f964e9` | 9 (3+6) |
| lag-01/agg_on_rag_on/r2 | consumer_lag | agg_on_rag_on | 2 | `8c063919` | 9 (2+7) |
| lag-02/agg_off_rag_on/r2 | consumer_lag | agg_off_rag_on | 2 | `a11f7bac` | 11 (3+8) |
| ttft-02/agg_on_rag_on/r1 | ttft_degradation | agg_on_rag_on | 1 | `b8f7a634` | 16 (5+11) |
| http5xx-02/agg_off_rag_on/r1 | http_5xx | agg_off_rag_on | 1 | `e9212a6b` | 11 (5+6) |

**Answer** = the E2 diagnosis `root_cause` + `"Suggested remediation: " +
suggestion`. **User input** = the original alert's `annotations.summary` and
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

Cited `file#section` refs are resolved against the corpus: exact path, path
suffix (the agent sometimes drops the document title), then leaf heading. Leaf
headings that exist under several variants (e.g. `Resolution`) are disambiguated
using the variant sections cited in the same diagnosis; if both variants are
cited (`imagepull-01`), both resolutions are included. Raw top-k retrieval
payloads were not persisted in E2, so the exact `search_runbook` queries are
recorded per sample instead; contexts are *cited* sections + evidence, not the
raw retrieval set.

## RAGAS metrics

All four use the real `ragas.metrics.collections` implementations; the runner
calls each metric's `ascore()` (RAGAS 0.4.4's async single-sample API) per
sample and records `value` and `to_dict()`.

| Reported name | RAGAS class (0.4.4) | Fields | Prompts (instructions in `judge_config.json`) |
|---|---|---|---|
| faithfulness | `Faithfulness` | user_input, response, retrieved_contexts | `StatementGeneratorPrompt` (`efe69dbe1b63f78a`), `NLIStatementPrompt` (`de6b422cd1e32125`) |
| answer_relevancy | `AnswerRelevancy` (strictness=3, embeddings) | user_input, response | `AnswerRelevancePrompt` (`6f22129e59e72026`) |
| context_precision | `ContextPrecisionWithReference` (`context_precision_with_reference`) | user_input, reference, retrieved_contexts | `ContextPrecisionPrompt` (`a0e564d8093211d6`) |
| context_recall | `ContextRecall` | user_input, retrieved_contexts, reference | `ContextRecallPrompt` (`13b2661a8319820b`) |

The prompt instructions, example counts and hashes are saved in
`judge_config.json`; the judge model, base URL, client and decoding defaults are
recorded there too.

## Results

### Aggregate (12 samples, all metric calls succeeded)

| Metric | Primary `ragas-2026-12-19` mean / median / min / max | Replicate `-r2` mean / median / min / max | Earlier observed run* |
|---|---|---|---|
| faithfulness | **0.8337** / 0.8712 / 0.5455 / 1.0000 | **0.8204** / 0.8712 / 0.5000 / 1.0000 | 0.8241 |
| answer_relevancy | **0.6724** / 0.7243 / 0.3876 / 0.7920 | **0.6738** / 0.7264 / 0.4107 / 0.7891 | 0.6715 |
| context_precision | **0.7274** / 0.6774 / 0.5139 / 1.0000 | **0.6700** / 0.6278 / 0.3381 / 0.9526 | 0.7379 |
| context_recall | **0.9167** / 1.0000 / 0.0000 / 1.0000 | **0.9167** / 1.0000 / 0.0000 / 1.0000 | 0.8333 |

\* One earlier run (12:11:06–12:11:52Z) was overwritten before the output-dir
fix (`--tag` did not select the directory); its console log is retained at
`logs/ragas-wrapper-out.log` and its means are shown for transparency only.
The two saved runs are the versioned artifacts. The three runs show judge
variance of roughly ±0.02 for faithfulness, ±0.003 for answer relevancy,
0.67–0.74 for context precision and 0.83–0.92 for context recall.

### Per-sample — primary run (`eval/results/ragas-2026-12-19`)

| Sample | faithfulness | answer_relevancy | context_precision | context_recall |
|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | 0.8333 | 0.7820 | 0.6441 | 1.0000 |
| pending-02/agg_off_rag_on/r2 | 0.9091 | 0.7254 | 0.5944 | 1.0000 |
| crashloop-01/agg_on_rag_on/r1 | 0.7143 | 0.7232 | 0.5450 | 1.0000 |
| crashloop-02/agg_off_rag_on/r2 | 1.0000 | 0.7694 | 0.5167 | 1.0000 |
| oom-01/agg_on_rag_on/r2 | 0.6429 | 0.7583 | 0.9526 | 1.0000 |
| oom-02/agg_off_rag_on/r1 | 0.6923 | 0.7920 | 0.9429 | **0.0000** |
| imagepull-01/agg_on_rag_on/r1 | 0.7500 | 0.7891 | 0.7878 | 1.0000 |
| pvc-01/agg_off_rag_on/r1 | 1.0000 | 0.6113 | 0.9094 | 1.0000 |
| lag-01/agg_on_rag_on/r2 | 0.9167 | 0.6223 | 1.0000 | 1.0000 |
| lag-02/agg_off_rag_on/r2 | 0.5455 | 0.5629 | 0.6114 | 1.0000 |
| ttft-02/agg_on_rag_on/r1 | 1.0000 | 0.5448 | 0.5139 | 1.0000 |
| http5xx-02/agg_off_rag_on/r1 | 1.0000 | 0.3876 | 0.7108 | 1.0000 |

Replicate values and all retry metadata are in
`eval/results/ragas-2026-12-19-r2/results.json`. Both runs agree on the main
interpretation: strong recall (11/12 = 1.0), high-ish faithfulness, moderate
context precision and answer relevancy.

## Findings and interpretation

1. **Grounding is mostly good but not perfect.** Faithfulness mean 0.82–0.83;
   the lowest samples are lag-02 (0.55–0.60), oom-01 (0.64), crashloop-01
   (0.67–0.71) and imagepull-01 (0.50–0.75, unstable). The diagnoses add
   operational/remediation detail and observed values that go beyond the cited
   corpus sections, which is what faithfulness penalises.
2. **Context recall is 1.0 for 11/12 samples; `oom-02` is a genuine citation
   coverage gap.** `oom-02` scored 0.0 in all three observed runs and in a
   3/3 targeted recheck. Its diagnosis cites `OOMKilled Runbook > Symptoms and
   alerts` and `> Evidence checklist`, but **not** `Variant B: memory growth
   under load`; the cited evidence shows OOMKilled, exit 137, a 64 MiB limit and
   two restarts, and the only working-set sample quoted is a post-restart
   ~0.8 MiB value. The reference claim "Container memory grows over time under
   load until it hits the limit" is therefore not attributable to the cited
   contexts. The deterministic rubric still scores the root cause correct.
   Actionable follow-up: the agent should cite the variant section for
   OOM memory-growth cases.
3. **Context precision is dragged down by breadth.** Mean 0.67–0.73; best for
   focused samples (lag-01 0.80–1.00, oom-01 0.953, pvc-01 0.909, oom-02 0.943)
   and lowest where contexts are numerous or contain both variants
   (ttft-02 0.514 with 16 contexts; imagepull-01 0.338–0.788 citing both
   Variant A and B; crashloop-01/02 ≈ 0.48–0.55). Contexts include every quoted
   observation, not just what the reference root cause needs, and RAGAS context
   precision is rank-weighted in evidence order.
4. **Answer relevancy (mean 0.67) is the weakest metric and should not be read
   as correctness.** Responses are long structured diagnoses with remediation;
   the user input is a short alert summary. The judge generates questions from
   the answer, so detail-heavy answers score lower (http5xx-02 0.39–0.41,
   ttft-02 0.545, lag-02 0.55–0.56) even though E2 root-cause accuracy for
   RAG-on arms was 100%. This is a known behaviour of the metric on verbose
   answers.
5. **`imagepull-01` evidence is ambiguous.** The scenario is a bad image tag
   (Variant A), but the captured live evidence contains `dial tcp ... connection
   refused` (registry egress was blocked on this machine), i.e. Variant B
   symptoms. The agent cited both variants and blended the explanation; the
   context-recall judge flipped 1.0, 1.0, 0.0 across three immediate repeats
   (saved runs recorded 1.0). Treat its context metrics as unstable and the
   underlying evidence as contaminated.
6. **Judge robustness.** RAGAS's `max_tokens=1024` truncates some structured
   judge outputs (`IncompleteOutputException: The output is incomplete due to a
   max_tokens length limit`); the runner retries each metric up to 3 times and
   records attempts. In the primary run, `imagepull-01` faithfulness needed 3
   attempts (final 0.75); in `-r2` it needed 2 (final 0.5); the earlier run had
   one retry on `http5xx-02` faithfulness. All other calls succeeded first try.
   A second attempt uses the same prompt, so retried values are still
   real judge outputs.

## Verified vs not verified

- **Verified:** real `ragas==0.4.4` imported and all four metrics executed with
  real DeepSeek judge calls; 12 samples × 4 metrics = 48 calls per run, all
  returned values; sample selection/citation hit verified; prompt instructions
  and versions saved; two versioned runs on disk; reproducibility commands
  below.
- **Not verified / not claimed:** human review or inter-annotator agreement; the
  legacy `ragas.evaluate` / `Dataset` batch export (we used the 0.4.4 async
  per-metric API, which is the same metric implementations); any judge other
  than `deepseek-chat`; raw top-k retrieval contexts (not persisted in E2);
  negative samples; the other 84 RAG-on tasks.

## Limitations

- n=12, one judge model, one reference sentence per scenario, no confidence
  intervals; context precision/recall depend on the judge's claim extraction.
- Contexts are reconstructed from citations rather than the exact top-k chunks
  the agent saw; evidence items are included, so precision partly reflects
  "all quoted observations" rather than "retrieved documents only".
- Answer relevancy uses MiniLM embeddings (DeepSeek has no embeddings endpoint),
  not the judge model's embeddings; values are not comparable to OpenAI-based
  RAGAS leaderboards.
- The `imagepull-01` and `oom-02` findings above are data/citation issues in the
  E2 answers, not judge bugs; they are reported rather than papered over.
- RAGAS 0.4.4's collections API differs from the older `ragas.metrics`
  `evaluate(...)` path used in many blog posts; prompt text and metric names are
  recorded in `judge_config.json` so results are reproducible with the pinned
  version.

## Reproduce

```powershell
$env:NO_PROXY='127.0.0.1,localhost'
# 1) rebuild the 12 samples + 33-query set (project venv, reads E2 artifacts + corpus)
.venv\Scripts\python.exe eval\ragas\build_dataset.py
# 2) install ragas into the isolated venv (only needed once; Tencent mirror)
#    see scripts/ragas-subset.ps1 -Bootstrap, or:
#    D:\Psoft\Python3.10\python.exe -m venv logs\ragas-venv
#    logs\ragas-venv\Scripts\python.exe -m pip install --index-url https://mirrors.cloud.tencent.com/pypi/simple ragas
# 3) run the real RAGAS metrics with the DeepSeek judge
./scripts/ragas-subset.ps1
./scripts/ragas-subset.ps1 -Tag 2026-12-19-r2
```

`eval/ragas/run_ragas.py` accepts `--limit N`, `--metrics`, `--concurrency`,
`--model`, `--base-url`, `--chroma-site-packages`; the wrapper tees the run to
`logs/ragas-subset-<tag>.log`. `RAGAS_DO_NOT_TRACK=true` must stay set on this
network.

## Files

- `eval/ragas/build_dataset.py` — query set + RAGAS sample builder
- `eval/ragas/run_ragas.py` — real RAGAS runner (isolated venv)
- `eval/ragas/queries_topk.json`, `eval/ragas/samples.json` — generated inputs
- `eval/ragas/run_topk_parity.py` — top-k + parity (see [rag.md](rag.md))
- `eval/results/ragas-2026-12-19/`, `eval/results/ragas-2026-12-19-r2/` — versioned results
- `scripts/ragas-subset.ps1` — bootstrap/run wrapper
- `logs/ragas-*`, `logs/ragas-venv/` — gitignored logs and venv
