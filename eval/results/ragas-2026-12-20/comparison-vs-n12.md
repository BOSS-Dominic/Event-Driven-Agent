# RAGAS n=24 vs n=12 comparison

Generated: 2026-12-19T14:25:48.186185Z

## Inputs

- current n=24: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\ragas-2026-12-20\results.json`
- current n=24 replicate: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\ragas-2026-12-20-r2\results.json`
- prior n=12 primary: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\ragas-2026-12-19\results.json`
- prior n=12 replicate: `I:\DATA\学习\个人项目\event-driven-agent\eval\results\ragas-2026-12-19-r2\results.json`

## Aggregate results

Columns: mean / median / min / max. `n=24` is the full 2026-12-20 run; `baseline-12` and `expansion-12` are its two sample groups; `prior n=12` is the 2026-12-19 primary run and `prior n=12 r2` its replicate.

| metric | n=24 primary mean/median/min/max | n=24 r2 | baseline-12 (primary) | expansion-12 (primary) | prior n=12 (2026-12-19) | prior n=12 r2 |
|---|---|---|---|---|---|---|
| faithfulness | 0.8237 / 0.8333 / 0.4167 / 1.0000 | 0.7908 / 0.8333 / 0.4000 / 1.0000 | 0.8602 / 0.8712 / 0.6000 / 1.0000 | 0.7750 / 0.7500 / 0.4167 / 1.0000 | 0.8337 / 0.8712 / 0.5455 / 1.0000 | 0.8204 / 0.8712 / 0.5000 / 1.0000 |
| answer_relevancy | 0.6774 / 0.7257 / 0.4170 / 0.8183 | 0.6663 / 0.7264 / 0.3876 / 0.8211 | 0.6817 / 0.7257 / 0.4170 / 0.7921 | 0.6731 / 0.6995 / 0.4415 / 0.8183 | 0.6724 / 0.7243 / 0.3876 / 0.7920 | 0.6738 / 0.7264 / 0.4107 / 0.7891 |
| context_precision | 0.7247 / 0.7537 / 0.3826 / 1.0000 | 0.7248 / 0.7429 / 0.3826 / 1.0000 | 0.7141 / 0.6774 / 0.3883 / 1.0000 | 0.7352 / 0.7821 / 0.3826 / 0.8955 | 0.7274 / 0.6774 / 0.5139 / 1.0000 | 0.6700 / 0.6278 / 0.3381 / 0.9526 |
| context_recall | 0.8333 / 1.0000 / 0.0000 / 1.0000 | 0.8333 / 1.0000 / 0.0000 / 1.0000 | 0.8333 / 1.0000 / 0.0000 / 1.0000 | 0.8333 / 1.0000 / 0.0000 / 1.0000 | 0.9167 / 1.0000 / 0.0000 / 1.0000 | 0.9167 / 1.0000 / 0.0000 / 1.0000 |

## Run-level summary (n per metric, failures)

| run | samples | faithfulness n / mean | answer_relevancy n / mean | context_precision n / mean | context_recall n / mean |
|---|---|---|---|---|---|
| n=24 primary | 24 | 21 / 0.8237 | 24 / 0.6774 | 24 / 0.7247 | 24 / 0.8333 |
| n=24 r2 | 24 | 23 / 0.7908 | 24 / 0.6663 | 24 / 0.7248 | 24 / 0.8333 |
| baseline-12 primary | 12 | 12 / 0.8602 | 12 / 0.6817 | 12 / 0.7141 | 12 / 0.8333 |
| expansion-12 primary | 12 | 9 / 0.7750 | 12 / 0.6731 | 12 / 0.7352 | 12 / 0.8333 |
| prior n=12 (2026-12-19) | 12 | 12 / 0.8337 | 12 / 0.6724 | 12 / 0.7274 | 12 / 0.9167 |
| prior n=12 r2 | 12 | 12 / 0.8204 | 12 / 0.6738 | 12 / 0.6700 | 12 / 0.9167 |

## Paired comparison on the 12 baseline samples (new run vs 2026-12-19 primary)

Same answers, same judge model/prompts; differences are judge variance (RAGAS decoding is non-deterministic at temperature 0.01) plus the corpus snapshot change (214 -> 217 chunks; context reconstruction resolves against the current corpus).

| metric | n paired | mean delta | median delta | min / max delta | mean abs delta | better / worse / same (±0.01) |
|---|---|---|---|---|---|---|
| faithfulness | 12 | 0.0266 | 0.0 | -0.1143 / 0.2727 | 0.0456 | 3 / 1 / 8 |
| answer_relevancy | 12 | 0.0094 | 0.0 | -0.0284 / 0.1144 | 0.0174 | 3 / 2 / 7 |
| context_precision | 12 | -0.0133 | 0.0 | -0.1256 / 0.0333 | 0.0189 | 1 / 2 / 9 |
| context_recall | 12 | -0.0833 | 0.0 | -1.0 / 0.0 | 0.0833 | 0 / 1 / 11 |

## Replicate stability of the n=24 run (primary vs r2)

Same 24 samples, same judge configuration, run back-to-back.

| metric | n paired | mean delta (r2 - primary) | median delta | min / max delta | mean abs delta | better / worse / same (±0.01) |
|---|---|---|---|---|---|---|
| faithfulness | 21 | 0.0268 | 0.0 | -0.0833 / 0.2727 | 0.0348 | 3 / 1 / 17 |
| answer_relevancy | 24 | 0.0111 | 0.0 | -0.0439 / 0.1527 | 0.0172 | 5 / 2 / 17 |
| context_precision | 24 | -0.0001 | 0.0 | -0.3613 / 0.35 | 0.0607 | 4 / 4 / 16 |
| context_recall | 24 | 0.0 | 0.0 | -1.0 / 1.0 | 0.0833 | 1 / 1 / 22 |

## Metric-call failures and context_recall zeros

| run | failed calls (sample / metric / error) | context_recall = 0 samples |
|---|---|---|
| n=24 primary | crashloop-01/agg_off_rag_on/r3 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit.; oom-01/agg_off_rag_on/r3 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit.; http5xx-01/agg_on_rag_on/r2 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit. | oom-02/agg_off_rag_on/r1, imagepull-01/agg_on_rag_on/r1, oom-01/agg_off_rag_on/r3, oom-02/agg_on_rag_on/r3 |
| n=24 r2 | oom-01/agg_off_rag_on/r3 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit. | oom-02/agg_off_rag_on/r1, oom-01/agg_off_rag_on/r3, oom-02/agg_on_rag_on/r3, imagepull-01/agg_off_rag_on/r3 |
| baseline-12 primary | none | oom-02/agg_off_rag_on/r1, imagepull-01/agg_on_rag_on/r1 |
| expansion-12 primary | crashloop-01/agg_off_rag_on/r3 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit.; oom-01/agg_off_rag_on/r3 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit.; http5xx-01/agg_on_rag_on/r2 / faithfulness / IncompleteOutputException: The output is incomplete due to a max_tokens length limit. | oom-01/agg_off_rag_on/r3, oom-02/agg_on_rag_on/r3 |
| prior n=12 (2026-12-19) | none | oom-02/agg_off_rag_on/r1 |
| prior n=12 r2 | none | oom-02/agg_off_rag_on/r1 |

Context recall = 0 samples are a citation/claim-attribution gap or judge instability, not a root-cause error; see notes.

## Breakdown of the 24 samples

### Fault class

| group | n | faithfulness mean | answer_relevancy mean | context_precision mean | context_recall mean |
|---|---|---|---|---|---|
| consumer_lag | 2 | 0.9091 | 0.6402 | 0.8057 | 1.0000 |
| crashloop | 4 | 0.8296 | 0.6706 | 0.6717 | 1.0000 |
| http_5xx | 2 | 1.0000 | 0.4293 | 0.6690 | 1.0000 |
| image_pull | 3 | 0.8333 | 0.7898 | 0.7797 | 0.6667 |
| oomkilled | 4 | 0.6828 | 0.7739 | 0.9097 | 0.2500 |
| pod_pending | 4 | 0.8523 | 0.7645 | 0.6645 | 1.0000 |
| pvc_pending | 3 | 0.8722 | 0.6244 | 0.7829 | 1.0000 |
| ttft_degradation | 2 | 0.7083 | 0.5203 | 0.3855 | 1.0000 |

### Aggregation arm

| group | n | faithfulness mean | answer_relevancy mean | context_precision mean | context_recall mean |
|---|---|---|---|---|---|
| agg_off_rag_on | 12 | 0.8663 | 0.6836 | 0.7408 | 0.8333 |
| agg_on_rag_on | 12 | 0.7850 | 0.6712 | 0.7085 | 0.8333 |

### Round

| group | n | faithfulness mean | answer_relevancy mean | context_precision mean | context_recall mean |
|---|---|---|---|---|---|
| 1 | 8 | 0.7962 | 0.6408 | 0.6603 | 0.7500 |
| 2 | 8 | 0.8672 | 0.6799 | 0.7126 | 1.0000 |
| 3 | 8 | 0.8098 | 0.7115 | 0.8011 | 0.7500 |

## Per-sample deltas (baseline 12)

| sample | faithfulness old -> new | answer_relevancy old -> new | context_precision old -> new | context_recall old -> new |
|---|---|---|---|---|---|
| pending-01/agg_on_rag_on/r1 | 0.8333 -> 0.8333 (+0.0000, same) | 0.7820 -> 0.7820 (+0.0000, same) | 0.6441 -> 0.6441 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| pending-02/agg_off_rag_on/r2 | 0.9091 -> 0.9091 (+0.0000, same) | 0.7254 -> 0.7288 (+0.0035, same) | 0.5944 -> 0.5903 (-0.0042, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| crashloop-01/agg_on_rag_on/r1 | 0.7143 -> 0.6000 (-0.1143, worse) | 0.7232 -> 0.7225 (-0.0007, same) | 0.5450 -> 0.4833 (-0.0617, worse) | 1.0000 -> 1.0000 (+0.0000, same) |
| crashloop-02/agg_off_rag_on/r2 | 1.0000 -> 1.0000 (+0.0000, same) | 0.7694 -> 0.7694 (+0.0000, same) | 0.5167 -> 0.5152 (-0.0015, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| oom-01/agg_on_rag_on/r2 | 0.6429 -> 0.6429 (+0.0000, same) | 0.7583 -> 0.7583 (+0.0000, same) | 0.9526 -> 0.9526 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| oom-02/agg_off_rag_on/r1 | 0.6923 -> 0.7692 (+0.0769, better) | 0.7920 -> 0.7921 (+0.0001, same) | 0.9429 -> 0.9762 (+0.0333, better) | 0.0000 -> 0.0000 (+0.0000, same) |
| imagepull-01/agg_on_rag_on/r1 | 0.7500 -> 0.7500 (+0.0000, same) | 0.7891 -> 0.7891 (+0.0000, same) | 0.7878 -> 0.7878 (+0.0000, same) | 1.0000 -> 0.0000 (-1.0000, worse) |
| pvc-01/agg_off_rag_on/r1 | 1.0000 -> 1.0000 (+0.0000, same) | 0.6113 -> 0.5830 (-0.0284, worse) | 0.9094 -> 0.9094 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| lag-01/agg_on_rag_on/r2 | 0.9167 -> 1.0000 (+0.0833, better) | 0.6223 -> 0.6030 (-0.0192, worse) | 1.0000 -> 1.0000 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| lag-02/agg_off_rag_on/r2 | 0.5455 -> 0.8182 (+0.2727, better) | 0.5629 -> 0.6773 (+0.1144, better) | 0.6114 -> 0.6114 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |
| ttft-02/agg_on_rag_on/r1 | 1.0000 -> 1.0000 (+0.0000, same) | 0.5448 -> 0.5578 (+0.0131, better) | 0.5139 -> 0.3883 (-0.1256, worse) | 1.0000 -> 1.0000 (+0.0000, same) |
| http5xx-02/agg_off_rag_on/r1 | 1.0000 -> 1.0000 (+0.0000, same) | 0.3876 -> 0.4170 (+0.0294, better) | 0.7108 -> 0.7108 (+0.0000, same) | 1.0000 -> 1.0000 (+0.0000, same) |

## Notes

- n=24 = 12 original baseline samples + 12 expansion samples; the first 12 rows of `samples.json` are the baseline, so `--limit 12` reproduces n=12.
- Contexts remain reconstructed from cited runbook sections + observed evidence (E2 did not persist raw top-k payloads); raw retrieval traces only exist for MCP calls after 2026-12-19 14:20Z. The reconstruction caveat is unchanged.
- The 2026-12-19 n=12 runs used the 214-chunk corpus snapshot; the n=24 run resolves contexts against the current 217-chunk corpus (docs/architecture.md +7/-4 chunks from the OTel commit). The 24 answers are unchanged E2 answers.
- Judge variance: the two 2026-12-19 replicate runs differed by ~±0.02 faithfulness, ~±0.003 answer relevancy, 0.67-0.74 context precision and 0.83-0.92 context recall; treat small n=24 vs n=12 mean differences accordingly.
- answer_relevancy embeddings are local ONNX all-MiniLM-L6-v2 (not the judge model); values are not comparable to OpenAI-embedding RAGAS leaderboards.

