"""Live per-scenario evaluation: keep each fault active while all arms diagnose it.

Why this exists: the first capture-once design evaluated incidents hours after
the fault was cleaned up. Agents query the live Kubernetes API and Prometheus;
the fault pod/PVC/alert was gone, so even a correct model could only produce
``insufficient_evidence`` (observed in a smoke test on pending-01). For a fair
evaluation the evidence must exist while the agent is diagnosing.

For each scenario this runner:
  1. triggers the real fault;
  2. waits for the real alert and captures the real raw event + 2 repeated
     firing notifications through the real gateway (same as eval.capture);
  3. replays those raw events through the real aggregator (window 300 vs 0)
     while the fault is still active;
  4. runs the 4 arms x 3 rounds = 12 tasks (24 diagnoses: on-arm tasks have one
     incident, off-arm tasks diagnose all three raw-event incidents) while the
     fault is still active;
  5. cleans the fault up and waits for the alert to resolve.

Raw events are stored under ``eval/data/capture/<scenario>/raw_events.json``;
live replay incidents under ``eval/data/live/<scenario>/``; per-scenario task
records under ``eval/results/live/<scenario>.jsonl``. At the end all scenarios
are merged into ``eval/results/agent_runs.jsonl`` and the replay aggregate files.

Run:
    .venv\\Scripts\\python -m eval.live_eval --skip ttft-01 ttft-02
    .venv\\Scripts\\python -m eval.live_eval --only ttft-01 ttft-02
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
import traceback
from datetime import timedelta
from pathlib import Path
from typing import Any

from edap.agent import DiagnosisAgent, GuardrailConfig, build_llm_from_env, load_mcp_tools
from edap.env import load_env
from eval import common as c
from eval.capture import ScenarioRun
from eval.replay import run_arm
from eval.run_agent_eval import ARMS, run_task

LIVE_RESULTS = c.EVAL_DIR / "results" / "live"
LIVE_DATA = c.DATA_DIR / "live"


async def align_to_window() -> None:
    """Keep an alert and its two repeats inside one 5-minute aggregation window."""
    now = c.now_utc()
    elapsed = (now.minute % 5) * 60 + now.second + now.microsecond / 1_000_000
    to_boundary = (300.0 - elapsed) % 300.0
    if to_boundary < 12.0:
        wait = to_boundary + 3.0
        print(f"[align] {wait:.1f}s to clear the 5-minute window boundary", flush=True)
        await asyncio.sleep(wait)


def initial_clean() -> None:
    print("resetting faults namespace, fault-http mode and aggregator", flush=True)
    c.kubectl("delete", "namespace", "faults", "--ignore-not-found", "--wait=true")
    c.kubectl("apply", "-f", "faults/namespace.yaml", check=True)
    try:
        c.http_json(f"{c.FAULT_HTTP_URL}/admin/mode?mode=ok", method="POST", payload={})
    except Exception as exc:  # noqa: BLE001
        print(f"warning: could not reset fault-http: {exc}", flush=True)
    c.compose("up", "-d", "--force-recreate", "--no-deps", "aggregator", check=True)


def read_tasks(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


def scenario_complete(path: Path, rounds: int, arms: list[dict[str, Any]]) -> bool:
    keys = {(int(r["round"]), r["arm"]) for r in read_tasks(path)}
    return len(keys) >= rounds * len(arms)


def merge_outputs() -> dict[str, Any]:
    """Merge all per-scenario task files and replay incidents."""
    LIVE_RESULTS.mkdir(parents=True, exist_ok=True)
    all_tasks: dict[tuple[int, str, str], dict[str, Any]] = {}
    for path in sorted(LIVE_RESULTS.glob("*.jsonl")):
        for record in read_tasks(path):
            key = (int(record["round"]), record["scenario_id"], record["arm"])
            all_tasks[key] = record
    ordered = [all_tasks[key] for key in sorted(all_tasks)]
    (c.EVAL_DIR / "results" / "agent_runs.jsonl").write_text(
        "\n".join(json.dumps(record, ensure_ascii=False) for record in ordered) + "\n",
        encoding="utf-8",
    )

    on_scenarios: dict[str, list[dict[str, Any]]] = {}
    off_scenarios: dict[str, list[dict[str, Any]]] = {}
    raw_counts: dict[str, int] = {}
    for path in sorted(LIVE_DATA.glob("*/incidents_on.json")):
        payload = c.read_json(path)
        sid = payload["scenario_id"]
        on_scenarios[sid] = payload["incidents"]
        raw_counts[sid] = payload["raw_event_count"]
    for path in sorted(LIVE_DATA.glob("*/incidents_off.json")):
        payload = c.read_json(path)
        off_scenarios[payload["scenario_id"]] = payload["incidents"]

    scenarios = c.load_scenarios()["scenarios"]
    order = [s["id"] for s in scenarios]
    on_ordered = {sid: on_scenarios[sid] for sid in order if sid in on_scenarios}
    off_ordered = {sid: off_scenarios[sid] for sid in order if sid in off_scenarios}
    if on_ordered:
        c.write_json(
            c.DATA_DIR / "replay" / "incidents_on.json",
            {
                "arm": "on",
                "aggregation_window_seconds": 300,
                "mode": "live per-scenario replay (fault active during diagnosis)",
                "scenarios": on_ordered,
                "raw_event_counts": {sid: raw_counts[sid] for sid in on_ordered},
                "produced_events": sum(raw_counts[sid] for sid in on_ordered),
                "consumed_incidents": sum(len(v) for v in on_ordered.values()),
                "unmapped_incidents": 0,
                "mismatches": {
                    sid: {"events": raw_counts[sid], "incidents": len(value)}
                    for sid, value in on_ordered.items()
                    if len(value) != 1
                },
            },
        )
        c.write_json(
            c.DATA_DIR / "replay" / "incidents_off.json",
            {
                "arm": "off",
                "aggregation_window_seconds": 0,
                "mode": "live per-scenario replay (fault active during diagnosis)",
                "scenarios": off_ordered,
                "raw_event_counts": {sid: raw_counts[sid] for sid in off_ordered},
                "produced_events": sum(raw_counts[sid] for sid in off_ordered),
                "consumed_incidents": sum(len(v) for v in off_ordered.values()),
                "unmapped_incidents": 0,
                "mismatches": {
                    sid: {"events": raw_counts[sid], "incidents": len(value)}
                    for sid, value in off_ordered.items()
                    if len(value) != raw_counts[sid]
                },
            },
        )
        c.write_json(
            c.DATA_DIR / "replay" / "replay_summary.json",
            {
                "mode": "live per-scenario replay",
                "scenarios": sorted(on_ordered),
                "on": {
                    "produced_events": sum(raw_counts[sid] for sid in on_ordered),
                    "consumed_incidents": sum(len(v) for v in on_ordered.values()),
                },
                "off": {
                    "produced_events": sum(raw_counts[sid] for sid in off_ordered),
                    "consumed_incidents": sum(len(v) for v in off_ordered.values()),
                },
            },
        )
    return {
        "tasks": len(ordered),
        "scenarios_with_tasks": sorted({t["scenario_id"] for t in ordered}),
        "scenarios_on": sorted(on_ordered),
        "scenarios_off": sorted(off_ordered),
    }


async def run_scenario(
    scenario: dict[str, Any],
    agents: dict[str, DiagnosisAgent],
    args: argparse.Namespace,
    semaphore: asyncio.Semaphore,
) -> dict[str, Any]:
    sid = scenario["id"]
    task_path = LIVE_RESULTS / f"{sid}.jsonl"
    if args.resume and not args.force and scenario_complete(task_path, args.rounds, ARMS):
        print(f"[{sid}] already complete ({args.rounds * len(ARMS)} tasks); skipping", flush=True)
        return {"scenario_id": sid, "skipped": True, "ok": True}
    run = ScenarioRun(scenario, c.DATA_DIR / "capture" / sid)
    started_at = c.now_utc() - timedelta(seconds=3)
    summary: dict[str, Any] = {"scenario_id": sid, "ok": False}
    try:
        await align_to_window()
        started_at = c.now_utc() - timedelta(seconds=3)
        print(f"[{sid}] trigger={scenario['trigger']} alert={scenario['expected_alert']}", flush=True)
        await run.trigger()
        await run.capture(started_at)
        events = run.captured["raw_events"]
        fingerprint = run.captured["fingerprint"]
        print(f"[{sid}] captured {len(events)} raw event(s); replaying through real aggregator", flush=True)
        event_ids = {event["event_id"]: sid for event in events}
        fingerprints = {fingerprint: sid}
        counts = {sid: len(events)}
        on_data = await run_arm("on", events, event_ids, fingerprints, counts)
        off_data = await run_arm("off", events, event_ids, fingerprints, counts)
        on_incidents = on_data["scenarios"].get(sid, [])
        off_incidents = off_data["scenarios"].get(sid, [])
        LIVE_DATA.mkdir(parents=True, exist_ok=True)
        c.write_json(
            LIVE_DATA / sid / "incidents_on.json",
            {"scenario_id": sid, "raw_event_count": len(events), "incidents": on_incidents},
        )
        c.write_json(
            LIVE_DATA / sid / "incidents_off.json",
            {"scenario_id": sid, "raw_event_count": len(events), "incidents": off_incidents},
        )
        if len(on_incidents) != 1:
            print(f"[{sid}] WARNING: aggregation-on produced {len(on_incidents)} incidents; using first", flush=True)
        if not on_incidents or not off_incidents:
            raise RuntimeError(f"replay produced on={len(on_incidents)} off={len(off_incidents)} incidents")
        print(
            f"[{sid}] replay on={len(on_incidents)} off={len(off_incidents)}; "
            f"running {args.rounds * len(ARMS)} tasks ({args.rounds * (1 + 1 + 3 + 3)} diagnoses)",
            flush=True,
        )
        tasks: list[tuple[dict[str, Any], int, str, list[dict[str, Any]]]] = []
        for round_number in range(1, args.rounds + 1):
            for arm in ARMS:
                incidents = on_incidents if arm["aggregation"] == "on" else off_incidents
                if arm["aggregation"] == "on":
                    incidents = incidents[:1]
                tasks.append((arm, round_number, sid, incidents))
        pending = [
            asyncio.create_task(
                run_task(agents[arm["name"]], arm, sid, round_number, incidents, semaphore)
            )
            for arm, round_number, sid, incidents in tasks
        ]
        records = await asyncio.gather(*pending)
        LIVE_RESULTS.mkdir(parents=True, exist_ok=True)
        task_path.write_text(
            "\n".join(json.dumps(record, ensure_ascii=False) for record in records) + "\n",
            encoding="utf-8",
        )
        summary.update(
            {
                "ok": True,
                "raw_events": len(events),
                "on_incidents": len(on_incidents),
                "off_incidents": len(off_incidents),
                "tasks": len(records),
                "llm_calls": sum(int(r["llm_calls"]) for r in records),
            }
        )
        print(
            f"[{sid}] tasks={len(records)} llm_calls={summary['llm_calls']}; cleaning up",
            flush=True,
        )
    except Exception as exc:  # noqa: BLE001 - report and continue with other scenarios
        summary["error"] = f"{type(exc).__name__}: {exc}"
        print(f"[{sid}] ERROR {summary['error']}", flush=True)
        traceback.print_exc()
    finally:
        try:
            await run.cleanup()
        except Exception as exc:  # noqa: BLE001
            print(f"[{sid}] CLEANUP ERROR {type(exc).__name__}: {exc}", flush=True)
    return summary


async def main() -> None:
    parser = argparse.ArgumentParser(description="Live per-scenario 4-arm evaluation")
    parser.add_argument("--only", nargs="*", default=None)
    parser.add_argument("--skip", nargs="*", default=None)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=6)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    load_env()
    scenarios = c.load_scenarios()["scenarios"]
    selected = [
        scenario
        for scenario in scenarios
        if (args.only is None or scenario["id"] in args.only)
        and scenario["id"] not in (args.skip or [])
    ]
    if not selected:
        print("no scenarios selected", flush=True)
        return
    # vLLM scenarios require the server; skip with a clear message instead of
    # spending the capture timeout if it is not up.
    for scenario in [s for s in selected if s["trigger"].startswith("vllm_")]:
        try:
            c.http_json("http://127.0.0.1:18080/health", timeout=3.0)
        except Exception as exc:  # noqa: BLE001
            print(f"WARNING: vLLM /health not ready ({exc}); skipping {scenario['id']}", flush=True)
            selected.remove(scenario)

    initial_clean()
    await asyncio.sleep(3)
    print("loading MCP tools and LLM...", flush=True)
    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    agents: dict[str, DiagnosisAgent] = {}
    for arm in ARMS:
        agents[arm["name"]] = DiagnosisAgent(
            llm, tools, GuardrailConfig(enabled=True, rag_enabled=arm["rag"])
        )
    semaphore = asyncio.Semaphore(max(1, args.concurrency))
    results = []
    for scenario in selected:
        results.append(await run_scenario(scenario, agents, args, semaphore))
        await asyncio.sleep(2)
    merged = merge_outputs()
    c.write_json(
        c.EVAL_DIR / "results" / "live_summary.json",
        {
            "run_at": c.iso(c.now_utc()),
            "rounds": args.rounds,
            "concurrency": args.concurrency,
            "scenario_results": results,
            "merged": merged,
        },
    )
    print(json.dumps({"scenario_results": results, "merged": merged}, indent=2), flush=True)


if __name__ == "__main__":
    asyncio.run(main())
