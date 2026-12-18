"""Run the 4-arm x 3-round x 16-scenario agent evaluation (192 tasks).

Arms: RAG on/off x aggregation on/off. Inputs are the real raw events captured
by ``eval.capture`` and replayed through the real aggregator by ``eval.replay``.
For aggregation-off tasks all raw-event incidents are diagnosed (so LLM-call
cost reflects the alert-storm amplification); scoring uses the first incident
per task and reports event/incident/LLM-call totals separately.

Run:
    .venv\\Scripts\\python -m eval.run_agent_eval --concurrency 4
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.agent import PROMPT_VERSION, DiagnosisAgent, GuardrailConfig, build_llm_from_env, load_mcp_tools
from edap.env import load_env
from eval import common as c

ARMS = [
    {"name": "agg_on_rag_on", "aggregation": "on", "rag": True},
    {"name": "agg_on_rag_off", "aggregation": "on", "rag": False},
    {"name": "agg_off_rag_on", "aggregation": "off", "rag": True},
    {"name": "agg_off_rag_off", "aggregation": "off", "rag": False},
]


def load_incidents() -> tuple[dict[str, dict[str, list[dict[str, Any]]]], dict[str, Any]]:
    replay_dir = c.DATA_DIR / "replay"
    data: dict[str, dict[str, list[dict[str, Any]]]] = {}
    for arm in ("on", "off"):
        path = replay_dir / f"incidents_{arm}.json"
        if not path.exists():
            raise FileNotFoundError(f"missing replay output {path}; run eval.replay first")
        payload = c.read_json(path)
        data[arm] = payload["scenarios"]
    meta = {}
    if (replay_dir / "replay_summary.json").exists():
        meta = c.read_json(replay_dir / "replay_summary.json")
    return data, meta


def load_done(path: Path) -> set[tuple[int, str, str]]:
    done: set[tuple[int, str, str]] = set()
    if not path.exists():
        return done
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except Exception:
            continue
        done.add((int(record["round"]), record["scenario_id"], record["arm"]))
    return done


async def run_task(
    agent: DiagnosisAgent,
    arm: dict[str, Any],
    scenario_id: str,
    round_number: int,
    incidents: list[dict[str, Any]],
    semaphore: asyncio.Semaphore,
) -> dict[str, Any]:
    async with semaphore:
        started = time.monotonic()
        results: list[dict[str, Any]] = []
        for incident in incidents:
            incident_started = time.monotonic()
            entry: dict[str, Any] = {
                "incident_id": incident.get("incident_id"),
                "event_count": incident.get("event_count"),
                "window_start": incident.get("window_start"),
                "window_seconds": incident.get("window_seconds"),
                "elapsed_seconds": None,
                "llm_calls": 0,
                "diagnosis": None,
                "tool_log": [],
                "step_count": 0,
                "error": None,
            }
            try:
                result = await agent.diagnose(incident)
                entry["diagnosis"] = result.diagnosis.model_dump()
                entry["tool_log"] = result.tool_log
                entry["step_count"] = result.step_count
                entry["llm_calls"] = result.step_count + 1  # agent turns + finalize
            except Exception as exc:  # noqa: BLE001 - recorded in results for review
                entry["error"] = f"{type(exc).__name__}: {exc}"
            entry["elapsed_seconds"] = round(time.monotonic() - incident_started, 2)
            results.append(entry)
        return {
            "round": round_number,
            "scenario_id": scenario_id,
            "arm": arm["name"],
            "aggregation": arm["aggregation"],
            "rag": arm["rag"],
            "incident_count": len(incidents),
            "llm_calls": sum(int(item.get("llm_calls") or 0) for item in results),
            "elapsed_seconds": round(time.monotonic() - started, 2),
            "incidents": results,
            "completed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        }


async def main() -> None:
    parser = argparse.ArgumentParser(description="Run the 192-task agent evaluation")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--only-round", type=int, default=None)
    parser.add_argument("--only-arm", default=None)
    parser.add_argument("--only-scenario", nargs="*", default=None)
    parser.add_argument(
        "--out",
        default=str(c.EVAL_DIR / "results" / "agent_runs.jsonl"),
    )
    args = parser.parse_args()
    c.load_env()
    scenarios = c.load_scenarios()["scenarios"]
    scenario_ids = [scenario["id"] for scenario in scenarios]
    if args.only_scenario:
        scenario_ids = [sid for sid in scenario_ids if sid in set(args.only_scenario)]
    incidents, replay_meta = load_incidents()
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    done = load_done(out_path) if args.resume else set()
    if not args.resume:
        out_path.write_text("", encoding="utf-8")

    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    agents: dict[str, DiagnosisAgent] = {}
    for arm in ARMS:
        if args.only_arm and arm["name"] != args.only_arm:
            continue
        agents[arm["name"]] = DiagnosisAgent(
            llm,
            tools,
            GuardrailConfig(enabled=True, rag_enabled=arm["rag"]),
        )
    meta = {
        "started_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "model": getattr(llm, "model_name", None) or getattr(llm, "model", None),
        "prompt_version": PROMPT_VERSION,
        "temperature": 0.0,
        "rounds": args.rounds,
        "arms": [arm["name"] for arm in ARMS if arm["name"] in agents],
        "scenarios": scenario_ids,
        "concurrency": args.concurrency,
        "replay": replay_meta,
    }
    c.write_json(out_path.parent / "run_meta.json", meta)

    tasks: list[tuple[dict[str, Any], int, str, list[dict[str, Any]]]] = []
    for round_number in range(1, args.rounds + 1):
        if args.only_round and round_number != args.only_round:
            continue
        for scenario_id in scenario_ids:
            for arm in ARMS:
                if arm["name"] not in agents:
                    continue
                arm_incidents = incidents[arm["aggregation"]].get(scenario_id, [])
                if not arm_incidents:
                    print(f"WARNING: no incidents for {scenario_id} aggregation={arm['aggregation']}", flush=True)
                    continue
                key = (round_number, scenario_id, arm["name"])
                if args.resume and key in done:
                    continue
                tasks.append((arm, round_number, scenario_id, arm_incidents))
    print(f"running {len(tasks)} tasks ({args.rounds} rounds, {len(agents)} arms, {len(scenario_ids)} scenarios)", flush=True)
    semaphore = asyncio.Semaphore(max(1, args.concurrency))
    completed = 0
    with out_path.open("a", encoding="utf-8") as handle:
        async def worker(task):
            arm, round_number, scenario_id, arm_incidents = task
            result = await run_task(
                agents[arm["name"]], arm, scenario_id, round_number, arm_incidents, semaphore
            )
            return result

        pending = [asyncio.create_task(worker(task)) for task in tasks]
        for future in asyncio.as_completed(pending):
            record = await future
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
            handle.flush()
            completed += 1
            if completed % 8 == 0 or completed == len(pending):
                print(
                    f"progress {completed}/{len(pending)} (last {record['round']} {record['scenario_id']} {record['arm']} "
                    f"llm_calls={record['llm_calls']})",
                    flush=True,
                )
    print(f"done: {completed} tasks; output {out_path}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
