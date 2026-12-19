"""Compare the n=24 RAGAS run with the n=12 baseline (and its replicate).

Reads the versioned results JSON files only (no re-judging):

- current n=24 run:  eval/results/ragas-2026-12-20/results.json
- prior n=12 primary: eval/results/ragas-2026-12-19/results.json
- prior n=12 replicate: eval/results/ragas-2026-12-19-r2/results.json

Reports: overall n=24, the baseline-12 and expansion-12 subsets of the new run,
paired per-sample deltas on the 12 baseline samples, prior-run judge variance,
and per-fault-class / per-arm / per-round breakdowns for the 24 samples.

Run with any Python 3.10 that has no extra deps (project venv is fine):
    .venv/Scripts/python.exe eval/ragas/compare_ragas.py
"""
from __future__ import annotations

import argparse
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
METRICS = ["faithfulness", "answer_relevancy", "context_precision", "context_recall"]


def load_results(path: Path) -> dict[str, Any]:
    payload = json.loads(path.read_text("utf-8"))
    return payload


def aggregate(samples: list[dict[str, Any]], metrics: list[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for metric in metrics:
        values = [
            float(sample["metrics"][metric]["value"])
            for sample in samples
            if sample.get("metrics", {}).get(metric, {}).get("value") is not None
        ]
        if not values:
            out[metric] = {"n": 0, "mean": None, "median": None, "min": None, "max": None, "stdev": None}
            continue
        out[metric] = {
            "n": len(values),
            "mean": round(statistics.fmean(values), 4),
            "median": round(statistics.median(values), 4),
            "min": round(min(values), 4),
            "max": round(max(values), 4),
            "stdev": round(statistics.pstdev(values), 4) if len(values) > 1 else 0.0,
        }
    return out


def fmt_stats(stats: dict[str, Any]) -> str:
    if not stats or stats.get("mean") is None:
        return "n/a"
    return f"{stats['mean']:.4f} / {stats['median']:.4f} / {stats['min']:.4f} / {stats['max']:.4f}"


def group_aggregate(
    samples: list[dict[str, Any]], key: str, metrics: list[str]
) -> dict[str, dict[str, Any]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for sample in samples:
        value = sample.get(key)
        if value is None and key == "round":
            value = sample.get("round")
        groups[str(value)].append(sample)
    return {
        name: {"n": len(rows), **aggregate(rows, metrics)}
        for name, rows in sorted(groups.items())
    }


def paired_deltas(
    current_samples: list[dict[str, Any]],
    prior_samples: list[dict[str, Any]],
    metrics: list[str],
    tolerance: float = 0.01,
) -> dict[str, Any]:
    prior_by_id = {sample["sample_id"]: sample for sample in prior_samples}
    rows: list[dict[str, Any]] = []
    for sample in current_samples:
        prior = prior_by_id.get(sample["sample_id"])
        if prior is None:
            continue
        row: dict[str, Any] = {"sample_id": sample["sample_id"]}
        for metric in metrics:
            new_value = sample["metrics"].get(metric, {}).get("value")
            old_value = prior["metrics"].get(metric, {}).get("value")
            if new_value is None or old_value is None:
                row[metric] = {"new": new_value, "old": old_value, "delta": None, "changed": None}
                continue
            delta = float(new_value) - float(old_value)
            if delta > tolerance:
                changed = "better"
            elif delta < -tolerance:
                changed = "worse"
            else:
                changed = "same"
            row[metric] = {
                "new": round(float(new_value), 4),
                "old": round(float(old_value), 4),
                "delta": round(delta, 4),
                "changed": changed,
            }
        rows.append(row)
    summary: dict[str, Any] = {}
    for metric in metrics:
        deltas = [row[metric]["delta"] for row in rows if row[metric]["delta"] is not None]
        counts = {"better": 0, "worse": 0, "same": 0}
        for row in rows:
            changed = row[metric]["changed"]
            if changed in counts:
                counts[changed] += 1
        summary[metric] = {
            "n_paired": len(deltas),
            "mean_delta": round(statistics.fmean(deltas), 4) if deltas else None,
            "median_delta": round(statistics.median(deltas), 4) if deltas else None,
            "min_delta": round(min(deltas), 4) if deltas else None,
            "max_delta": round(max(deltas), 4) if deltas else None,
            "abs_mean_delta": round(statistics.fmean(abs(d) for d in deltas), 4)
            if deltas
            else None,
            "counts_tolerance_0.01": counts,
        }
    return {"rows": rows, "summary": summary, "tolerance": tolerance}


def write_markdown(path: Path, payload: dict[str, Any]) -> None:
    lines: list[str] = []
    lines.append("# RAGAS n=24 vs n=12 comparison")
    lines.append("")
    lines.append(f"Generated: {payload['generated_at']}")
    lines.append("")
    lines.append("## Inputs")
    lines.append("")
    for key, value in payload["inputs"].items():
        lines.append(f"- {key}: `{value}`")
    lines.append("")
    lines.append("## Aggregate results")
    lines.append("")
    lines.append(
        "Columns: mean / median / min / max. `n=24` is the full 2026-12-20 run; "
        "`baseline-12` and `expansion-12` are its two sample groups; `prior n=12` is the "
        "2026-12-19 primary run and `prior n=12 r2` its replicate."
    )
    lines.append("")
    lines.append(
        "| metric | n=24 primary mean/median/min/max | n=24 r2 | baseline-12 (primary) | expansion-12 (primary) | prior n=12 (2026-12-19) | prior n=12 r2 |"
    )
    lines.append("|---|---|---|---|---|---|---|")
    for metric in METRICS:
        overall = payload["aggregate"]["n24"][metric]
        overall_r2 = payload["aggregate_r2"]["n24"][metric]
        base = payload["aggregate"]["baseline_n12"][metric]
        exp = payload["aggregate"]["expansion_n12"][metric]
        prior = payload["prior"]["primary"][metric]
        prior_r2 = payload["prior"]["r2"][metric]
        lines.append(
            f"| {metric} | {fmt_stats(overall)} | {fmt_stats(overall_r2)} | {fmt_stats(base)} | {fmt_stats(exp)} | {fmt_stats(prior)} | {fmt_stats(prior_r2)} |"
        )
    lines.append("")
    lines.append("## Run-level summary (n per metric, failures)")
    lines.append("")
    lines.append("| run | samples | faithfulness n / mean | answer_relevancy n / mean | context_precision n / mean | context_recall n / mean |")
    lines.append("|---|---|---|---|---|---|")
    for name, block, samples in payload["run_summary"]:
        cells = []
        for metric in METRICS:
            stats = block[metric]
            cells.append(
                "n/a"
                if stats["mean"] is None
                else f"{stats['n']} / {stats['mean']:.4f}"
            )
        lines.append(f"| {name} | {len(samples)} | " + " | ".join(cells) + " |")
    lines.append("")
    lines.append("## Paired comparison on the 12 baseline samples (new run vs 2026-12-19 primary)")
    lines.append("")
    lines.append(
        "Same answers, same judge model/prompts; differences are judge variance (RAGAS decoding is non-deterministic "
        "at temperature 0.01) plus the corpus snapshot change (214 -> 217 chunks; context reconstruction resolves against the current corpus)."
    )
    lines.append("")
    lines.append("| metric | n paired | mean delta | median delta | min / max delta | mean abs delta | better / worse / same (±0.01) |")
    lines.append("|---|---|---|---|---|---|---|")
    for metric in METRICS:
        block = payload["paired"]["summary"][metric]
        counts = block["counts_tolerance_0.01"]
        lines.append(
            f"| {metric} | {block['n_paired']} | {block['mean_delta']} | {block['median_delta']} | "
            f"{block['min_delta']} / {block['max_delta']} | {block['abs_mean_delta']} | "
            f"{counts['better']} / {counts['worse']} / {counts['same']} |"
        )
    lines.append("")
    lines.append("## Replicate stability of the n=24 run (primary vs r2)")
    lines.append("")
    lines.append("Same 24 samples, same judge configuration, run back-to-back.")
    lines.append("")
    lines.append("| metric | n paired | mean delta (r2 - primary) | median delta | min / max delta | mean abs delta | better / worse / same (±0.01) |")
    lines.append("|---|---|---|---|---|---|---|")
    for metric in METRICS:
        block = payload["replicate_deltas"]["summary"][metric]
        counts = block["counts_tolerance_0.01"]
        lines.append(
            f"| {metric} | {block['n_paired']} | {block['mean_delta']} | {block['median_delta']} | "
            f"{block['min_delta']} / {block['max_delta']} | {block['abs_mean_delta']} | "
            f"{counts['better']} / {counts['worse']} / {counts['same']} |"
        )
    lines.append("")
    lines.append("## Metric-call failures and context_recall zeros")
    lines.append("")
    lines.append("| run | failed calls (sample / metric / error) | context_recall = 0 samples |")
    lines.append("|---|---|---|")
    for name, block, samples in payload["run_summary"]:
        failures = [
            f"{sample['sample_id']} / {metric} / {entry.get('error')}"
            for sample in samples
            for metric, entry in sample["metrics"].items()
            if entry.get("value") is None
        ]
        zeros = [
            sample["sample_id"]
            for sample in samples
            if sample["metrics"].get("context_recall", {}).get("value") == 0.0
        ]
        lines.append(
            f"| {name} | {'; '.join(failures) if failures else 'none'} | {', '.join(zeros) if zeros else 'none'} |"
        )
    lines.append("")
    lines.append("Context recall = 0 samples are a citation/claim-attribution gap or judge instability, not a root-cause error; see notes.")
    lines.append("")
    lines.append("## Breakdown of the 24 samples")
    lines.append("")
    for group_name, label in (
        ("by_fault_class", "Fault class"),
        ("by_arm", "Aggregation arm"),
        ("by_round", "Round"),
    ):
        lines.append(f"### {label}")
        lines.append("")
        lines.append("| group | n | " + " | ".join(f"{metric} mean" for metric in METRICS) + " |")
        lines.append("|---|---|" + "---|" * len(METRICS))
        for name, block in payload["breakdowns"][group_name].items():
            cells = " | ".join(
                "n/a" if block[metric]["mean"] is None else f"{block[metric]['mean']:.4f}"
                for metric in METRICS
            )
            lines.append(f"| {name} | {block['n']} | {cells} |")
        lines.append("")
    lines.append("## Per-sample deltas (baseline 12)")
    lines.append("")
    lines.append(
        "| sample | " + " | ".join(f"{metric} old -> new" for metric in METRICS) + " |"
    )
    lines.append("|---|---|---|---|---|---|")
    for row in payload["paired"]["rows"]:
        cells = []
        for metric in METRICS:
            item = row[metric]
            cells.append(
                "n/a"
                if item["delta"] is None
                else f"{item['old']:.4f} -> {item['new']:.4f} ({item['delta']:+.4f}, {item['changed']})"
            )
        lines.append(f"| {row['sample_id']} | " + " | ".join(cells) + " |")
    lines.append("")
    lines.append("## Notes")
    lines.append("")
    for note in payload["notes"]:
        lines.append(f"- {note}")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current", default=str(REPO / "eval" / "results" / "ragas-2026-12-20" / "results.json"))
    parser.add_argument("--current-r2", default=str(REPO / "eval" / "results" / "ragas-2026-12-20-r2" / "results.json"))
    parser.add_argument("--prior", default=str(REPO / "eval" / "results" / "ragas-2026-12-19" / "results.json"))
    parser.add_argument("--prior-r2", default=str(REPO / "eval" / "results" / "ragas-2026-12-19-r2" / "results.json"))
    parser.add_argument("--out-dir", default=str(REPO / "eval" / "results" / "ragas-2026-12-20"))
    args = parser.parse_args()

    current = load_results(Path(args.current))
    current_r2 = load_results(Path(args.current_r2))
    prior = load_results(Path(args.prior))
    prior_r2 = load_results(Path(args.prior_r2))
    samples = current["samples"]
    samples_r2 = current_r2["samples"]
    baseline_samples = [
        sample
        for sample in samples
        if sample.get("sample_group") == "baseline_n12"
    ] or samples[:12]
    expansion_samples = [
        sample
        for sample in samples
        if sample.get("sample_group") == "expansion_n12"
    ] or samples[12:]

    payload: dict[str, Any] = {
        "generated_at": current.get("completed_at"),
        "inputs": {
            "current n=24": args.current,
            "current n=24 replicate": args.current_r2,
            "prior n=12 primary": args.prior,
            "prior n=12 replicate": args.prior_r2,
        },
        "aggregate": {
            "n24": aggregate(samples, METRICS),
            "baseline_n12": aggregate(baseline_samples, METRICS),
            "expansion_n12": aggregate(expansion_samples, METRICS),
        },
        "aggregate_r2": {
            "n24": aggregate(samples_r2, METRICS),
            "baseline_n12": aggregate(
                [s for s in samples_r2 if s.get("sample_group") == "baseline_n12"] or samples_r2[:12],
                METRICS,
            ),
            "expansion_n12": aggregate(
                [s for s in samples_r2 if s.get("sample_group") == "expansion_n12"] or samples_r2[12:],
                METRICS,
            ),
        },
        "prior": {
            "primary": prior["summary"],
            "r2": prior_r2["summary"],
        },
        "run_summary": [
            ("n=24 primary", aggregate(samples, METRICS), samples),
            ("n=24 r2", aggregate(samples_r2, METRICS), samples_r2),
            ("baseline-12 primary", aggregate(baseline_samples, METRICS), baseline_samples),
            (
                "expansion-12 primary",
                aggregate(expansion_samples, METRICS),
                expansion_samples,
            ),
            ("prior n=12 (2026-12-19)", prior["summary"], prior["samples"]),
            ("prior n=12 r2", prior_r2["summary"], prior_r2["samples"]),
        ],
        "paired": paired_deltas(baseline_samples, prior["samples"], METRICS),
        "replicate_deltas": paired_deltas(samples, samples_r2, METRICS),
        "breakdowns": {
            "by_fault_class": group_aggregate(samples, "fault_class", METRICS),
            "by_arm": group_aggregate(samples, "arm", METRICS),
            "by_round": group_aggregate(samples, "round", METRICS),
        },
        "notes": [
            "n=24 = 12 original baseline samples + 12 expansion samples; the first 12 rows of `samples.json` are the baseline, so `--limit 12` reproduces n=12.",
            "Contexts remain reconstructed from cited runbook sections + observed evidence (E2 did not persist raw top-k payloads); raw retrieval traces only exist for MCP calls after 2026-12-19 14:20Z. The reconstruction caveat is unchanged.",
            "The 2026-12-19 n=12 runs used the 214-chunk corpus snapshot; the n=24 run resolves contexts against the current 217-chunk corpus (docs/architecture.md +7/-4 chunks from the OTel commit). The 24 answers are unchanged E2 answers.",
            "Judge variance: the two 2026-12-19 replicate runs differed by ~±0.02 faithfulness, ~±0.003 answer relevancy, 0.67-0.74 context precision and 0.83-0.92 context recall; treat small n=24 vs n=12 mean differences accordingly.",
            "answer_relevancy embeddings are local ONNX all-MiniLM-L6-v2 (not the judge model); values are not comparable to OpenAI-embedding RAGAS leaderboards.",
        ],
    }
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    payload["artifacts"] = {
        "json": str(out_dir / "comparison-vs-n12.json"),
        "md": str(out_dir / "comparison-vs-n12.md"),
    }
    (out_dir / "comparison-vs-n12.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    write_markdown(out_dir / "comparison-vs-n12.md", payload)
    print(f"wrote {out_dir / 'comparison-vs-n12.md'}")
    print(f"wrote {out_dir / 'comparison-vs-n12.json'}")
    for metric in METRICS:
        print(
            f"[n24] {metric}: {payload['aggregate']['n24'][metric]['mean']} "
            f"(baseline-12 {payload['aggregate']['baseline_n12'][metric]['mean']}, "
            f"expansion-12 {payload['aggregate']['expansion_n12'][metric]['mean']}, "
            f"prior n=12 {payload['prior']['primary'][metric]['mean']})"
        )


if __name__ == "__main__":
    main()
