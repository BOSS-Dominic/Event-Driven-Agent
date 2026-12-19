"""Score the 192-task agent evaluation and write CSV/Markdown summaries.

Root-cause accuracy uses the deterministic rubric in eval/rubric.yaml.
Tool selection: expected core tools from scenarios/scenarios.yaml.
Evidence hit: required_evidence_keywords present in evidence/root cause/summary.
Citation hit: expected runbook source appears in evidence for the first incident.
Scoring uses the first incident of each task; LLM calls are summed over all
incidents actually diagnosed in the task (aggregation-off tasks diagnose every
raw-event incident, so their call count reflects the alert-storm amplification).
"""
from __future__ import annotations

import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

import yaml

from eval import common as c


def load_runs(path: Path) -> list[dict[str, Any]]:
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


def match_groups(text: str, groups: list[list[str]]) -> bool:
    lowered = text.lower()
    return all(any(phrase.lower() in lowered for phrase in group) for group in groups)


def first_incident(task: dict[str, Any]) -> dict[str, Any]:
    incidents = task.get("incidents") or []
    return incidents[0] if incidents else {}


def score_task(
    task: dict[str, Any],
    scenarios: dict[str, dict[str, Any]],
    rubric: dict[str, Any],
    raw_counts: dict[str, int],
) -> dict[str, Any]:
    scenario_id = task["scenario_id"]
    scenario = scenarios[scenario_id]
    first = first_incident(task)
    diagnosis = first.get("diagnosis") or {}
    error = first.get("error")
    status = diagnosis.get("status") if diagnosis else None
    root_text = " ".join(
        str(diagnosis.get(key, "")) for key in ("root_cause", "suggestion", "summary")
    )
    groups = rubric.get("scenarios", {}).get(scenario_id, {}).get("root_cause_groups", [])
    root_correct = bool(diagnosis) and status == "diagnosed" and match_groups(root_text, groups)

    evidence = diagnosis.get("evidence", []) if diagnosis else []
    evidence_text = " ".join(
        [str(item.get("source", "")) + " " + str(item.get("detail", "")) for item in evidence]
        + [root_text]
    ).lower()
    required = scenario.get("required_evidence_keywords", [])
    evidence_hits = [kw for kw in required if kw.lower() in evidence_text]
    evidence_all = bool(required) and len(evidence_hits) == len(required)
    evidence_hit_rate = len(evidence_hits) / len(required) if required else 0.0

    expected_runbook = scenario.get("expected_runbook", "")
    citation_hit = bool(expected_runbook) and any(
        expected_runbook.lower() in (str(item.get("source", "")) + " " + str(item.get("detail", ""))).lower()
        for item in evidence
    )

    used_tools: list[str] = []
    for entry in first.get("tool_log", []) or []:
        name = entry.get("tool")
        if name:
            used_tools.append(name)
    expected_tools = scenario.get("expected_tools_core", [])
    tool_hits = [tool for tool in expected_tools if tool in used_tools]
    tool_recall = len(tool_hits) / len(expected_tools) if expected_tools else 0.0
    tool_exact = bool(expected_tools) and set(expected_tools) <= set(used_tools)

    return {
        "round": task["round"],
        "scenario_id": scenario_id,
        "arm": task["arm"],
        "aggregation": task["aggregation"],
        "rag": task["rag"],
        "status": status,
        "error": error or first.get("error"),
        "root_cause_correct": root_correct,
        "evidence_all": evidence_all,
        "evidence_hit_rate": round(evidence_hit_rate, 4),
        "citation_hit": citation_hit,
        "tool_recall": round(tool_recall, 4),
        "tool_exact": tool_exact,
        "tools_used": sorted(set(used_tools)),
        "steps": first.get("step_count", 0),
        "first_incident_llm_calls": first.get("llm_calls", 0),
        "task_llm_calls": task.get("llm_calls", 0),
        "incident_count": task.get("incident_count", 0),
        "raw_event_count": raw_counts.get(scenario_id, 0),
        "elapsed_seconds": first.get("elapsed_seconds"),
        "root_cause": diagnosis.get("root_cause", ""),
        "severity": diagnosis.get("severity", ""),
        "suggestion": diagnosis.get("suggestion", ""),
        "evidence": evidence,
        "actions": diagnosis.get("actions", []),
    }


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    arms = sorted({row["arm"] for row in rows})
    summary: dict[str, Any] = {}
    for arm in arms:
        arm_rows = [row for row in rows if row["arm"] == arm]
        by_round: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in arm_rows:
            by_round[row["round"]].append(row)
        round_accuracy = [
            sum(1 for row in items if row["root_cause_correct"]) / len(items)
            for items in by_round.values()
            if items
        ]
        round_citation = [
            sum(1 for row in items if row["citation_hit"]) / len(items)
            for items in by_round.values()
            if items
        ]
        summary[arm] = {
            "tasks": len(arm_rows),
            "rounds": len(by_round),
            "root_cause_accuracy": round(
                sum(1 for row in arm_rows if row["root_cause_correct"]) / len(arm_rows), 4
            ),
            "root_cause_round_min": round(min(round_accuracy), 4) if round_accuracy else None,
            "root_cause_round_max": round(max(round_accuracy), 4) if round_accuracy else None,
            "tool_exact_accuracy": round(
                sum(1 for row in arm_rows if row["tool_exact"]) / len(arm_rows), 4
            ),
            "mean_tool_recall": round(statistics.mean(row["tool_recall"] for row in arm_rows), 4),
            "evidence_all_rate": round(
                sum(1 for row in arm_rows if row["evidence_all"]) / len(arm_rows), 4
            ),
            "mean_evidence_hit_rate": round(
                statistics.mean(row["evidence_hit_rate"] for row in arm_rows), 4
            ),
            "citation_hit_rate": round(
                sum(1 for row in arm_rows if row["citation_hit"]) / len(arm_rows), 4
            ),
            "citation_round_min": round(min(round_citation), 4) if round_citation else None,
            "citation_round_max": round(max(round_citation), 4) if round_citation else None,
            "insufficient_evidence_rate": round(
                sum(1 for row in arm_rows if row["status"] == "insufficient_evidence") / len(arm_rows),
                4,
            ),
            "error_rate": round(
                sum(1 for row in arm_rows if row["error"]) / len(arm_rows), 4
            ),
            "avg_steps": round(statistics.mean(row["steps"] for row in arm_rows), 2),
            "total_llm_calls": sum(row["task_llm_calls"] for row in arm_rows),
            "avg_llm_calls_per_task": round(
                statistics.mean(row["task_llm_calls"] for row in arm_rows), 2
            ),
            "total_incidents": sum(row["incident_count"] for row in arm_rows),
            "total_raw_events": sum(row["raw_event_count"] for row in arm_rows),
        }
    return summary


def write_csv(path: Path, rows: list[dict[str, Any]], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({field: row.get(field) for field in fields})


def main() -> None:
    runs_path = c.EVAL_DIR / "results" / "agent_runs.jsonl"
    records = load_runs(runs_path)
    scenarios = c.scenario_by_id()
    rubric = yaml.safe_load((c.EVAL_DIR / "rubric.yaml").read_text(encoding="utf-8"))
    replay_on = c.read_json(c.DATA_DIR / "replay" / "incidents_on.json")
    raw_counts = replay_on.get("raw_event_counts", {})
    rows = [score_task(task, scenarios, rubric, raw_counts) for task in records]
    out_dir = c.EVAL_DIR / "results"
    out_dir.mkdir(parents=True, exist_ok=True)

    per_fields = [
        "round", "scenario_id", "arm", "aggregation", "rag", "status", "error",
        "root_cause_correct", "evidence_all", "evidence_hit_rate", "citation_hit",
        "tool_recall", "tool_exact", "steps", "first_incident_llm_calls",
        "task_llm_calls", "incident_count", "raw_event_count", "elapsed_seconds",
        "severity", "root_cause", "suggestion",
    ]
    write_csv(out_dir / "per_scenario.csv", rows, per_fields)
    (out_dir / "task_scores.jsonl").write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n",
        encoding="utf-8",
    )
    summary = summarize(rows)
    summary_rows = [{"arm": arm, **values} for arm, values in summary.items()]
    summary_fields = list(summary_rows[0].keys()) if summary_rows else []
    write_csv(out_dir / "summary.csv", summary_rows, summary_fields)
    c.write_json(out_dir / "summary.json", summary)

    lines = [
        "# EDAP evaluation summary",
        "",
        f"Tasks: **{len(records)}** (16 scenarios × 3 rounds × 4 arms) — "
        f"model/agent runs recorded in `agent_runs.jsonl`; scoring uses the first incident per task.",
        "",
        "| Arm | Tasks | Root-cause acc. | Round range | Tool exact | Mean tool recall | Evidence all | Citation hit | Avg steps | LLM calls (total) | Avg LLM/task | Incidents | Raw events |",
        "|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for arm, s in summary.items():
        lines.append(
            f"| {arm} | {s['tasks']} | {s['root_cause_accuracy']:.1%} | "
            f"{s['root_cause_round_min']:.1%}–{s['root_cause_round_max']:.1%} | "
            f"{s['tool_exact_accuracy']:.1%} | {s['mean_tool_recall']:.1%} | "
            f"{s['evidence_all_rate']:.1%} | {s['citation_hit_rate']:.1%} | "
            f"{s['avg_steps']:.2f} | {s['total_llm_calls']} | {s['avg_llm_calls_per_task']:.2f} | "
            f"{s['total_incidents']} | {s['total_raw_events']} |"
        )
    lines += [
        "",
        "## Method notes",
        "",
        "- **Live per-scenario**: each real fault stayed active while its 12 tasks (4 arms × 3 rounds) diagnosed it, so Kubernetes/Prometheus evidence existed during every diagnosis. Source: `eval/live_eval.py`.",
        "- Per scenario: the real alert + two repeated firing notifications through the real gateway (same labels/fingerprint, fresh startsAt) = 3 raw events; replayed immediately through the real Go aggregator.",
        "- Aggregation ON (`AGGREGATION_WINDOW=300`) → 1 incident per scenario; OFF (`AGGREGATION_WINDOW=0`) → 1 incident per raw event. RAG on/off is `AGENT_RAG_ENABLED=true/false`.",
        "- Aggregation-off tasks diagnose all 3 raw-event incidents; LLM calls are summed over them (honest alert-storm cost); root-cause/tool/citation metrics are scored on the first incident per task, with 3-round min/max shown.",
        "- Root-cause accuracy uses the deterministic keyword-group rubric in `eval/rubric.yaml`; it is not an LLM judge. Negative samples are outside the 192 tasks.",
        "- Model `deepseek-chat`, temperature 0, prompt `2026-12-19.1`; a first-pass 180-task run (prompt `2026-12-18.4`, before the runbook/prompt fixes) is archived under `eval/results/e1/` for comparison.",
    ]
    (out_dir / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines[:14]))
    print(f"\nwrote {out_dir / 'summary.md'}")


if __name__ == "__main__":
    main()
