#!/usr/bin/env python3
"""Seed the incident case store from archived E2 evaluation results.

Reads the real E2 agent runs (``eval/results/agent_runs.jsonl``) and the
matching replay incidents (``eval/data/replay/incidents_on.json``) and writes
one case per scenario into the JSONL case store. This is the "prior incidents"
corpus for the memory A/B: it is historical reference data, not feedback.

Run:
    .venv\\Scripts\\python scripts\\memory_seed.py --reset
    .venv\\Scripts\\python scripts\\memory_seed.py --arm agg_on_rag_on --round 1 \\
        --memory-dir .edap/memory-ab --out eval/results/memory-seed.json
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from edap.case_memory import CaseMemory, utc_now  # noqa: E402

DEFAULT_RUNS = ROOT / "eval" / "results" / "agent_runs.jsonl"
DEFAULT_REPLAY = ROOT / "eval" / "data" / "replay" / "incidents_on.json"
DEFAULT_OUT = ROOT / "eval" / "results" / "memory-seed.json"


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    if not path.exists():
        return records
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            try:
                records.append(json.loads(line))
            except ValueError:
                continue
    return records


def load_replay_incidents(path: Path) -> dict[str, list[dict[str, Any]]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    scenarios = payload.get("scenarios", payload)
    if not isinstance(scenarios, dict):
        raise ValueError(f"unexpected replay payload shape in {path}")
    return {
        str(scenario_id): [item for item in items if isinstance(item, dict)]
        for scenario_id, items in scenarios.items()
    }


def _pick_incident(task: dict[str, Any], replay_incidents: list[dict[str, Any]]) -> dict[str, Any] | None:
    task_incidents = task.get("incidents") or []
    if not task_incidents:
        return None
    first = task_incidents[0]
    incident_id = str(first.get("incident_id") or "")
    if incident_id:
        for incident in replay_incidents:
            if str(incident.get("incident_id") or "") == incident_id:
                return incident
    # Fallback: match the window start; E2 tasks carry the incident ids.
    window_start = str(first.get("window_start") or "")
    if window_start:
        for incident in replay_incidents:
            if str(incident.get("window_start") or "") == window_start:
                return incident
    return replay_incidents[0] if len(replay_incidents) == 1 else None


def seed_from_runs(
    memory: CaseMemory,
    *,
    runs_path: Path = DEFAULT_RUNS,
    replay_path: Path = DEFAULT_REPLAY,
    arm: str = "agg_on_rag_on",
    round_number: int | None = 1,
    scenarios: list[str] | None = None,
    reset: bool = False,
    source: str = "e2_seed",
) -> dict[str, Any]:
    """Seed one case per scenario from real E2 results (round 1 by default)."""
    if reset:
        memory.reset()
    runs = read_jsonl(runs_path)
    replay = load_replay_incidents(replay_path)
    wanted = set(scenarios or [])

    by_scenario: dict[str, list[dict[str, Any]]] = {}
    for task in runs:
        if task.get("arm") != arm:
            continue
        sid = str(task.get("scenario_id") or "")
        if not sid or (wanted and sid not in wanted):
            continue
        if round_number is not None and int(task.get("round", 0)) != int(round_number):
            continue
        by_scenario.setdefault(sid, []).append(task)

    written: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for sid in sorted(by_scenario):
        # Latest round for this scenario (round_number=None), else the requested one.
        tasks = sorted(by_scenario[sid], key=lambda item: int(item.get("round", 0)))
        task = tasks[-1]
        task_incidents = task.get("incidents") or []
        if not task_incidents:
            skipped.append({"scenario_id": sid, "reason": "no_incident"})
            continue
        first = task_incidents[0]
        if first.get("error"):
            skipped.append({"scenario_id": sid, "reason": f"e2_error: {first['error']}"})
            continue
        diagnosis = first.get("diagnosis")
        if not isinstance(diagnosis, dict):
            skipped.append({"scenario_id": sid, "reason": "no_diagnosis"})
            continue
        incident = _pick_incident(task, replay.get(sid, []))
        if incident is None:
            skipped.append({"scenario_id": sid, "reason": "incident_payload_not_found"})
            continue
        tool_log = first.get("tool_log") or []
        metadata = {
            "scenario_id": sid,
            "e2_arm": arm,
            "e2_round": int(task.get("round", 0)),
            "e2_incident_id": str(first.get("incident_id") or ""),
            "e2_llm_calls": int(task.get("llm_calls") or 0),
            "e2_elapsed_seconds": task.get("elapsed_seconds"),
            "e2_tool_calls": len(tool_log),
            # The archived 192-task E2 runs were produced with prompt 2026-12-19.1.
            "e2_prompt_version": "2026-12-19.1",
            "e2_completed_at": task.get("completed_at", ""),
        }
        created_at = (
            str(incident.get("created_at") or "")
            or str(task.get("completed_at") or "")
            or utc_now()
        )
        case = memory.record_case(
            incident,
            diagnosis,
            source=source,
            outcome_state="unknown",
            metadata=metadata,
            created_at=created_at,
        )
        written.append(
            {
                "scenario_id": sid,
                "case_id": case["case_id"],
                "incident_id": case["incident"]["incident_id"],
                "type": case["incident"]["type"],
                "created_at": case["created_at"],
            }
        )
    return {
        "generated_at": utc_now(),
        "runs_path": str(runs_path),
        "replay_path": str(replay_path),
        "arm": arm,
        "round": round_number,
        "memory_dir": str(memory.directory),
        "cases_written": len(written),
        "cases": written,
        "skipped": skipped,
        "stats": memory.stats(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed the case store from E2 results")
    parser.add_argument("--runs", default=str(DEFAULT_RUNS))
    parser.add_argument("--replay", default=str(DEFAULT_REPLAY))
    parser.add_argument("--memory-dir", default=".edap/memory")
    parser.add_argument("--arm", default="agg_on_rag_on")
    parser.add_argument("--round", type=int, default=1)
    parser.add_argument("--scenarios", nargs="*", default=None)
    parser.add_argument("--reset", action="store_true", help="delete the store files first")
    parser.add_argument("--out", default=str(DEFAULT_OUT))
    args = parser.parse_args()

    memory = CaseMemory(args.memory_dir)
    summary = seed_from_runs(
        memory,
        runs_path=Path(args.runs),
        replay_path=Path(args.replay),
        arm=args.arm,
        round_number=args.round,
        scenarios=args.scenarios,
        reset=args.reset,
    )
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "cases"}, ensure_ascii=False, indent=2))
    print(f"wrote {out_path} ({summary['cases_written']} cases)")


if __name__ == "__main__":
    main()
