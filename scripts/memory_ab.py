#!/usr/bin/env python3
"""Small live memory A/B: memory-on vs memory-off on real faults.

For each selected scenario this script:
  1. triggers the real fault (kind manifest), waits for the real Prometheus alert
     and the real Alertmanager webhook -> gateway -> raw_events delivery;
  2. reads the real incident produced by the live aggregator on the ``incidents``
     topic (the same incident the live agent consumer sees);
  3. while the fault is still active, diagnoses it twice:
       - memory_off: in-process agent, AGENT_MEMORY_ENABLED=false (no injection);
       - memory_on:  dedicated API instance (:18067) with AGENT_MEMORY_ENABLED=true
         and AGENT_MEMORY_DIR=<seeded store>, AGENT_MEMORY_RECORD=false; the API
         response exposes the injected "similar past cases" section;
  4. scores root cause (deterministic rubric), evidence keywords, citation and
     tool usage against scenarios/scenarios.yaml, records tool calls/latency;
  5. cleans the fault up and waits for the alert to clear.

The store is seeded from archived E2 results (one case per scenario, run 1 of
agg_on_rag_on) before the run. Those historical cases include the same scenario
classes, so this measures recurrence/retrieval, not generalisation to unseen
faults; the report records whether the top matches were the same scenario.

Run:
    .venv\\Scripts\\python scripts\\memory_ab.py
    .venv\\Scripts\\python scripts\\memory_ab.py --scenarios crashloop-01 oom-01 imagepull-01 pvc-01
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.request
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import yaml  # noqa: E402
from aiokafka import AIOKafkaConsumer  # noqa: E402

from edap.agent import (  # noqa: E402
    PROMPT_VERSION,
    DiagnosisAgent,
    GuardrailConfig,
    build_llm_from_env,
    load_mcp_tools,
)
from edap.case_memory import CaseMemory, utc_now  # noqa: E402
from edap.env import load_env  # noqa: E402
from eval import common as c  # noqa: E402
from eval.capture import ScenarioRun  # noqa: E402
from eval.score import match_groups  # noqa: E402
from memory_seed import seed_from_runs  # noqa: E402

DEFAULT_SCENARIOS = ["crashloop-01", "oom-01", "imagepull-01", "pvc-01"]
DEFAULT_MEMORY_DIR = ".edap/memory-ab"
# 18067 was mentioned to the security teammate for their isolated memory test.
DEFAULT_API_PORT = 18068
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


# ---------------------------------------------------------------------------
# live incident fetch (real aggregator output)
# ---------------------------------------------------------------------------
async def fetch_live_incidents(
    event_ids: set[str], *, timeout: float = 45.0
) -> list[dict[str, Any]]:
    """Read real incidents from the live `incidents` topic matching event ids."""
    consumer = AIOKafkaConsumer(
        "incidents",
        bootstrap_servers=[c.KAFKA_BOOTSTRAP],
        group_id=f"memory-ab-{uuid.uuid4().hex[:8]}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and not event_ids.issubset({e for e in seen}):
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            try:
                incident = json.loads(record.value)
            except (TypeError, ValueError):
                continue
            if not isinstance(incident, dict):
                continue
            event_id = str((incident.get("event") or {}).get("event_id") or "")
            if event_id in event_ids:
                seen.add(event_id)
                found.append(incident)
        # Short grace period for any extra incidents carrying the same event ids.
        grace = time.monotonic() + 1.5
        while time.monotonic() < grace:
            try:
                record = await asyncio.wait_for(consumer.getone(), timeout=0.4)
            except asyncio.TimeoutError:
                break
            try:
                incident = json.loads(record.value)
            except (TypeError, ValueError):
                continue
            if isinstance(incident, dict):
                event_id = str((incident.get("event") or {}).get("event_id") or "")
                if event_id in event_ids and not any(
                    item.get("incident_id") == incident.get("incident_id") for item in found
                ):
                    found.append(incident)
    finally:
        await consumer.stop()
    return found


# ---------------------------------------------------------------------------
# API helpers
# ---------------------------------------------------------------------------
def http_json(url: str, *, method: str = "GET", payload: Any | None = None, timeout: float = 240.0) -> Any:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with _OPENER.open(request, timeout=timeout) as response:
        body = response.read()
    return json.loads(body) if body else None


def start_api(memory_dir: Path, port: int, expected_cases: int, log_path: Path) -> tuple[subprocess.Popen[bytes], Any]:
    env = os.environ.copy()
    env.update(
        {
            "AGENT_MEMORY_ENABLED": "true",
            "AGENT_MEMORY_DIR": str(memory_dir),
            # A/B must not grow the store while it is measuring retrieval.
            "AGENT_MEMORY_RECORD": "false",
            "AGENT_API_HOST": "127.0.0.1",
            "AGENT_API_PORT": str(port),
            "NO_PROXY": "127.0.0.1,localhost",
        }
    )
    log_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(log_path, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, "-m", "edap.api"],
        cwd=str(ROOT),
        env=env,
        stdout=handle,
        stderr=subprocess.STDOUT,
    )
    deadline = time.monotonic() + 45.0
    last_error = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            handle.close()
            raise RuntimeError(
                f"API exited early ({proc.returncode}); see {log_path}: "
                f"{log_path.read_text(encoding='utf-8', errors='replace')[-1200:]}"
            )
        try:
            health = http_json(f"http://127.0.0.1:{port}/healthz", timeout=3.0)
            if health.get("status") == "ok" and int(health.get("memory_cases", 0)) == expected_cases:
                return proc, handle
            last_error = f"health={health}"
        except Exception as exc:  # noqa: BLE001 - poll until ready
            last_error = f"{type(exc).__name__}: {exc}"
        time.sleep(0.5)
    handle.close()
    proc.terminate()
    raise TimeoutError(f"API on :{port} not ready with {expected_cases} memory cases ({last_error})")


def stop_process(proc: subprocess.Popen[bytes] | None, handle: Any | None = None) -> None:
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    if handle is not None:
        try:
            handle.close()
        except Exception:  # noqa: BLE001
            pass


# ---------------------------------------------------------------------------
# diagnosis + scoring
# ---------------------------------------------------------------------------
def _memory_entry_from_direct(result: Any, cases_by_id: dict[str, dict[str, Any]]) -> dict[str, Any]:
    compact = []
    for case in getattr(result, "memory_cases", []) or []:
        stored = cases_by_id.get(str(case.get("case_id", ""))) or {}
        compact.append(
            {
                "case_id": str(case.get("case_id", "")),
                "score": case.get("score"),
                "type": case.get("type", ""),
                "incident_id": case.get("incident_id", ""),
                "scenario_id": (stored.get("metadata") or {}).get("scenario_id", ""),
                "source": case.get("source", ""),
                "outcome_state": case.get("outcome_state", ""),
            }
        )
    return {
        "enabled": bool(getattr(result, "memory_enabled", False)),
        "cases": compact,
        "context_chars": len(str(getattr(result, "memory_context", "") or "")),
        "context": str(getattr(result, "memory_context", "") or ""),
    }


def _memory_entry_from_api(
    memory: dict[str, Any], cases_by_id: dict[str, dict[str, Any]]
) -> dict[str, Any]:
    compact = []
    for case in memory.get("cases") or []:
        if not isinstance(case, dict):
            continue
        stored = cases_by_id.get(str(case.get("case_id", ""))) or {}
        compact.append(
            {
                "case_id": str(case.get("case_id", "")),
                "score": case.get("score"),
                "type": case.get("type", ""),
                "incident_id": case.get("incident_id", ""),
                "scenario_id": (stored.get("metadata") or {}).get("scenario_id", ""),
                "source": stored.get("source", ""),
                "outcome_state": (stored.get("outcome") or {}).get("state", ""),
            }
        )
    return {
        "enabled": bool(memory.get("enabled", False)),
        "cases": compact,
        "context_chars": int(memory.get("context_chars", 0) or 0),
        "context": str(memory.get("context", "") or ""),
    }


def score_entry(
    scenario: dict[str, Any],
    arm: str,
    incident: dict[str, Any],
    diagnosis: dict[str, Any],
    tool_log: list[dict[str, Any]],
    rubric: dict[str, Any],
    elapsed: float,
    memory: dict[str, Any],
    **extra: Any,
) -> dict[str, Any]:
    sid = str(scenario["id"])
    status = diagnosis.get("status")
    root_text = " ".join(
        str(diagnosis.get(key, "")) for key in ("root_cause", "suggestion", "summary")
    )
    groups = (rubric.get("scenarios", {}).get(sid) or {}).get("root_cause_groups", [])
    root_correct = bool(groups) and status == "diagnosed" and match_groups(root_text, groups)
    evidence = diagnosis.get("evidence") or []
    evidence_text = " ".join(
        [str(item.get("source", "")) + " " + str(item.get("detail", "")) for item in evidence]
        + [root_text]
    ).lower()
    required = scenario.get("required_evidence_keywords", [])
    evidence_hits = [kw for kw in required if kw.lower() in evidence_text]
    expected_runbook = str(scenario.get("expected_runbook", ""))
    citation_hit = bool(expected_runbook) and any(
        expected_runbook.lower()
        in (str(item.get("source", "")) + " " + str(item.get("detail", ""))).lower()
        for item in evidence
    )
    used_tools = [str(entry.get("tool")) for entry in tool_log if entry.get("tool")]
    expected_tools = scenario.get("expected_tools_core", [])
    tool_hits = [tool for tool in expected_tools if tool in used_tools]
    tool_recall = len(tool_hits) / len(expected_tools) if expected_tools else 0.0
    tool_exact = bool(expected_tools) and set(expected_tools) <= set(used_tools)
    structured = [
        {
            "operation": action.get("operation", ""),
            "namespace": action.get("namespace", ""),
            "deployment": action.get("deployment", ""),
            "params": action.get("params", {}),
        }
        for action in (diagnosis.get("actions") or [])
        if isinstance(action, dict) and action.get("operation")
    ]
    retrieved_scenarios = [case.get("scenario_id", "") for case in memory.get("cases") or []]
    return {
        "arm": arm,
        "scenario_id": sid,
        "incident_id": incident.get("incident_id", ""),
        "incident_type": incident.get("type", ""),
        "alertname": (incident.get("event", {}).get("payload", {}) or {}).get("alertname", ""),
        "elapsed_seconds": round(elapsed, 2),
        "step_count": int(extra.get("step_count", 0)),
        "tool_calls": len(tool_log),
        "tools_used": sorted(set(used_tools)),
        "tool_log": tool_log,
        "root_cause": diagnosis.get("root_cause", ""),
        "root_cause_correct": root_correct,
        "evidence_all": bool(required) and len(evidence_hits) == len(required),
        "citation_hit": citation_hit,
        "tool_recall": round(tool_recall, 4),
        "tool_exact": tool_exact,
        "structured_actions": structured,
        "evidence_count": len(evidence),
        "evidence_sources": [str(item.get("source", "")) for item in evidence],
        "diagnosis": diagnosis,
        "memory": memory,
        "memory_context_present": bool(memory.get("context")),
        "retrieved_scenario_ids": retrieved_scenarios,
        "same_scenario_hit": sid in retrieved_scenarios,
        "error": extra.get("error"),
    }


async def run_scenario(
    scenario: dict[str, Any],
    args: argparse.Namespace,
    *,
    off_agent: DiagnosisAgent,
    on_agent: DiagnosisAgent | None,
    rubric: dict[str, Any],
    cases_by_id: dict[str, dict[str, Any]],
    api_base: str | None,
    warm_state: dict[str, Any],
) -> list[dict[str, Any]]:
    sid = str(scenario["id"])
    # Captured raw events are local scratch data (gitignored logs/), not eval data.
    run = ScenarioRun(scenario, ROOT / "logs" / "memory-ab" / sid)
    started_at = c.now_utc() - timedelta(seconds=3)
    entries: list[dict[str, Any]] = []
    try:
        print(f"[{sid}] trigger={scenario['trigger']} alert={scenario['expected_alert']}", flush=True)
        await run.trigger()
        await run.capture(started_at)
        events = run.captured["raw_events"]
        # The aggregator emits one incident for the first event of the fingerprint
        # window and suppresses the repeated notifications, so wait for the first
        # raw event's incident.
        event_ids = {str(events[0]["event_id"])}
        print(f"[{sid}] captured {len(events)} raw events; waiting for live incident", flush=True)
        incidents = await fetch_live_incidents(event_ids, timeout=45.0)
        if not incidents:
            raise RuntimeError(f"no live incident found for event ids {sorted(event_ids)}")
        incident = sorted(
            incidents,
            key=lambda item: (str(item.get("window_start") or ""), str(item.get("incident_id") or "")),
        )[0]
        print(
            f"[{sid}] live incident {incident.get('incident_id')} type={incident.get('type')} "
            f"event_count={incident.get('event_count')}",
            flush=True,
        )
        if args.on_arm_mode == "api" and api_base and not warm_state.get("warm"):
            # Warm up the API agent (MCP tools + LLM client init) so the first
            # measured on-arm call is not penalised by process startup.
            try:
                warm = http_json(
                    f"{api_base}/diagnose", method="POST", payload={"incident": incident}, timeout=240.0
                )
                warm_state["warm"] = True
                warm_state["root_cause"] = (warm.get("diagnosis") or {}).get("root_cause", "")
                print(f"[{sid}] API warm-up diagnosis complete (not scored)", flush=True)
            except Exception as exc:  # noqa: BLE001 - warm-up failure is reported, not fatal
                warm_state["warm_error"] = f"{type(exc).__name__}: {exc}"
                print(f"[{sid}] API warm-up failed: {warm_state['warm_error']}", flush=True)

        # Arm 1: memory off (in-process, no injection).
        started = time.monotonic()
        try:
            result = await off_agent.diagnose(incident)
            elapsed = time.monotonic() - started
            memory = _memory_entry_from_direct(result, cases_by_id)
            entries.append(
                score_entry(
                    scenario,
                    "memory_off",
                    incident,
                    result.diagnosis.model_dump(),
                    result.tool_log,
                    rubric,
                    elapsed,
                    memory,
                    step_count=result.step_count,
                )
            )
            print(
                f"[{sid}] memory_off root_correct={entries[-1]['root_cause_correct']} "
                f"tools={entries[-1]['tools_used']} elapsed={elapsed:.1f}s",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001 - recorded for review
            elapsed = time.monotonic() - started
            entries.append(
                score_entry(
                    scenario,
                    "memory_off",
                    incident,
                    {},
                    [],
                    rubric,
                    elapsed,
                    {"enabled": False, "cases": [], "context_chars": 0, "context": ""},
                    error=f"{type(exc).__name__}: {exc}",
                )
            )
            print(f"[{sid}] memory_off ERROR {type(exc).__name__}: {exc}", flush=True)

        # Arm 2: memory on (dedicated API instance with AGENT_MEMORY_ENABLED=true).
        started = time.monotonic()
        if args.on_arm_mode == "api" and api_base:
            try:
                response = await asyncio.to_thread(
                    lambda: http_json(
                        f"{api_base}/diagnose",
                        method="POST",
                        payload={"incident": incident},
                        timeout=240.0,
                    )
                )
                elapsed = time.monotonic() - started
                memory = _memory_entry_from_api(response.get("memory") or {}, cases_by_id)
                entries.append(
                    score_entry(
                        scenario,
                        "memory_on",
                        incident,
                        response.get("diagnosis") or {},
                        response.get("tool_log") or [],
                        rubric,
                        elapsed,
                        memory,
                        step_count=int(response.get("step_count", 0)),
                    )
                )
                print(
                    f"[{sid}] memory_on root_correct={entries[-1]['root_cause_correct']} "
                    f"cases={[(c.get('scenario_id'), c.get('score')) for c in memory['cases']]} "
                    f"elapsed={elapsed:.1f}s",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001
                elapsed = time.monotonic() - started
                entries.append(
                    score_entry(
                        scenario,
                        "memory_on",
                        incident,
                        {},
                        [],
                        rubric,
                        elapsed,
                        {"enabled": True, "cases": [], "context_chars": 0, "context": ""},
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )
                print(f"[{sid}] memory_on ERROR {type(exc).__name__}: {exc}", flush=True)
        else:
            assert on_agent is not None
            try:
                result = await on_agent.diagnose(incident)
                elapsed = time.monotonic() - started
                memory = _memory_entry_from_direct(result, cases_by_id)
                entries.append(
                    score_entry(
                        scenario,
                        "memory_on",
                        incident,
                        result.diagnosis.model_dump(),
                        result.tool_log,
                        rubric,
                        elapsed,
                        memory,
                        step_count=result.step_count,
                    )
                )
                print(
                    f"[{sid}] memory_on root_correct={entries[-1]['root_cause_correct']} "
                    f"cases={[(c.get('scenario_id'), c.get('score')) for c in memory['cases']]} "
                    f"elapsed={elapsed:.1f}s",
                    flush=True,
                )
            except Exception as exc:  # noqa: BLE001
                elapsed = time.monotonic() - started
                entries.append(
                    score_entry(
                        scenario,
                        "memory_on",
                        incident,
                        {},
                        [],
                        rubric,
                        elapsed,
                        {"enabled": True, "cases": [], "context_chars": 0, "context": ""},
                        error=f"{type(exc).__name__}: {exc}",
                    )
                )
                print(f"[{sid}] memory_on ERROR {type(exc).__name__}: {exc}", flush=True)
        entries[0]["live_incident"] = incident
    finally:
        try:
            await run.cleanup()
        except Exception as exc:  # noqa: BLE001
            print(f"[{sid}] CLEANUP ERROR {type(exc).__name__}: {exc}", flush=True)
    return entries


# ---------------------------------------------------------------------------
# summary
# ---------------------------------------------------------------------------
def summarize(entries: list[dict[str, Any]]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for arm in ("memory_off", "memory_on"):
        rows = [entry for entry in entries if entry.get("arm") == arm]
        if not rows:
            continue
        successful = [row for row in rows if not row.get("error")]
        elapsed = [float(row["elapsed_seconds"]) for row in successful]
        summary[arm] = {
            "tasks": len(rows),
            "errors": len(rows) - len(successful),
            "root_cause_correct": sum(1 for row in rows if row.get("root_cause_correct")),
            "root_cause_accuracy": round(
                sum(1 for row in rows if row.get("root_cause_correct")) / max(1, len(rows)), 4
            ),
            "evidence_all": sum(1 for row in rows if row.get("evidence_all")),
            "citation_hit": sum(1 for row in rows if row.get("citation_hit")),
            "tool_exact": sum(1 for row in rows if row.get("tool_exact")),
            "mean_tool_recall": round(statistics.mean(row["tool_recall"] for row in rows), 4),
            "mean_tool_calls": round(statistics.mean(row["tool_calls"] for row in rows), 2),
            "mean_steps": round(statistics.mean(row["step_count"] for row in rows), 2),
            "mean_elapsed_seconds": round(statistics.mean(elapsed), 2) if elapsed else None,
            "median_elapsed_seconds": round(statistics.median(elapsed), 2) if elapsed else None,
            "mean_evidence_count": round(statistics.mean(row["evidence_count"] for row in rows), 2),
            "memory_contexts_present": sum(1 for row in rows if row.get("memory_context_present")),
            "mean_memory_context_chars": round(
                statistics.mean(int((row.get("memory") or {}).get("context_chars", 0)) for row in rows), 1
            ),
            "same_scenario_top1": sum(
                1
                for row in rows
                if (row.get("retrieved_scenario_ids") or [""])[0] == row.get("scenario_id")
            ),
            "structured_actions": [
                {"scenario_id": row["scenario_id"], "actions": row["structured_actions"]}
                for row in rows
                if row.get("structured_actions")
            ],
        }
    paired: list[dict[str, Any]] = []
    scenario_ids = sorted({row["scenario_id"] for row in entries})
    for sid in scenario_ids:
        off = next((row for row in entries if row["scenario_id"] == sid and row["arm"] == "memory_off"), None)
        on = next((row for row in entries if row["scenario_id"] == sid and row["arm"] == "memory_on"), None)
        paired.append(
            {
                "scenario_id": sid,
                "root_correct": {"memory_off": bool(off and off.get("root_cause_correct")), "memory_on": bool(on and on.get("root_cause_correct"))},
                "tool_calls": {"memory_off": off.get("tool_calls") if off else None, "memory_on": on.get("tool_calls") if on else None},
                "steps": {"memory_off": off.get("step_count") if off else None, "memory_on": on.get("step_count") if on else None},
                "elapsed_seconds": {"memory_off": off.get("elapsed_seconds") if off else None, "memory_on": on.get("elapsed_seconds") if on else None},
                "retrieved_scenarios": on.get("retrieved_scenario_ids") if on else [],
                "retrieved_cases": [
                    {
                        "scenario_id": case.get("scenario_id", ""),
                        "type": case.get("type", ""),
                        "score": case.get("score"),
                    }
                    for case in ((on or {}).get("memory") or {}).get("cases", [])
                ],
                "same_scenario_hit": bool(on and on.get("same_scenario_hit")),
                "memory_context_chars": (on.get("memory") or {}).get("context_chars") if on else 0,
            }
        )
    return {"arms": summary, "paired": paired}


def write_markdown(report: dict[str, Any], path: Path) -> None:
    arms = report["summary"]["arms"]
    lines = [
        "# Memory A/B (live, small subset)",
        "",
        f"Generated {report['generated_at']} | model `{report['model']}` | prompt `{report['prompt_version']}`",
        f"Scenarios: {', '.join(report['scenarios'])} ({len(report['tasks'])} tasks = {len(report['scenarios'])} scenarios x 2 arms).",
        f"Memory store: `{report['memory']['directory']}` seeded from E2 `{report['memory']['seed']['arm']}` round {report['memory']['seed']['round']} ({report['memory']['seed']['cases_written']} cases).",
        "",
        "| Arm | Tasks | Errors | Root-cause correct | Evidence all | Citation hit | Tool exact | Mean tool calls | Mean steps | Mean latency (s) | Median latency (s) | Memory contexts |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for arm in ("memory_off", "memory_on"):
        s = arms.get(arm)
        if not s:
            continue
        lines.append(
            f"| {arm} | {s['tasks']} | {s['errors']} | {s['root_cause_correct']}/{s['tasks']} "
            f"({s['root_cause_accuracy']:.0%}) | {s['evidence_all']} | {s['citation_hit']} | {s['tool_exact']} | "
            f"{s['mean_tool_calls']} | {s['mean_steps']} | {s['mean_elapsed_seconds']} | "
            f"{s['median_elapsed_seconds']} | {s['memory_contexts_present']} |"
        )
    lines += ["", "## Paired per scenario", "", "| Scenario | Root off/on | Tool calls off/on | Steps off/on | Latency off/on (s) | Retrieved (on) |", "|---|---|---|---|---|---|"]
    for row in report["summary"]["paired"]:
        cases = row.get("retrieved_cases")
        if cases:
            retrieved = ", ".join(
                f"{c.get('scenario_id') or c.get('type')}:{c.get('score')}" for c in cases
            ) or "-"
        else:
            retrieved = ", ".join(str(c) for c in row.get("retrieved_scenarios", [])) or "-"
        lines.append(
            f"| {row['scenario_id']} | {row['root_correct']['memory_off']}/{row['root_correct']['memory_on']} | "
            f"{row['tool_calls']['memory_off']}/{row['tool_calls']['memory_on']} | "
            f"{row['steps']['memory_off']}/{row['steps']['memory_on']} | "
            f"{row['elapsed_seconds']['memory_off']}/{row['elapsed_seconds']['memory_on']} | {retrieved} |"
        )
    lines += [
        "",
        "## Method / caveats",
        "",
        "- Real faults stayed active while both arms diagnosed the same live incident (real alert -> Alertmanager -> gateway -> `raw_events` -> live aggregator -> `incidents`).",
        "- `memory_off`: in-process agent, `AGENT_MEMORY_ENABLED=false`. `memory_on`: dedicated API on a free port with `AGENT_MEMORY_ENABLED=true`, `AGENT_MEMORY_RECORD=false`, same seeded store; the API response exposes the injected prompt section.",
        "- The E2 seed includes historical cases for the same scenario classes (recurrence/retrieval test, not unseen-fault generalisation); `same_scenario_top1` counts that.",
        "- Latency is wall-clock for one diagnosis; the API's agent initialisation is warmed up before the first measured on-arm call.",
        "- Live agent consumer (old code) also processes the same real alerts and writes pending-approval actions on `actions`; that is separate from this measurement and not auto-approved.",
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------
async def main() -> None:
    parser = argparse.ArgumentParser(description="Small live memory-on/off A/B")
    parser.add_argument("--scenarios", nargs="*", default=DEFAULT_SCENARIOS)
    parser.add_argument("--memory-dir", default=DEFAULT_MEMORY_DIR)
    parser.add_argument("--runs", default=str(ROOT / "eval" / "results" / "agent_runs.jsonl"))
    parser.add_argument("--replay", default=str(ROOT / "eval" / "data" / "replay" / "incidents_on.json"))
    parser.add_argument("--seed-arm", default="agg_on_rag_on")
    parser.add_argument("--seed-round", type=int, default=1)
    parser.add_argument("--on-arm-mode", choices=["api", "direct"], default="api")
    parser.add_argument("--api-port", type=int, default=DEFAULT_API_PORT)
    parser.add_argument("--api-url", default="", help="use an already-running memory-enabled API")
    parser.add_argument("--out", default="")
    args = parser.parse_args()

    load_env()
    os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")
    scenarios_by_id = c.scenario_by_id()
    scenarios = [scenarios_by_id[sid] for sid in args.scenarios]
    rubric = yaml.safe_load((c.EVAL_DIR / "rubric.yaml").read_text(encoding="utf-8"))

    stamp = c.now_utc().strftime("%Y%m%dT%H%M%SZ")
    out_base = Path(args.out) if args.out else c.EVAL_DIR / "results" / f"memory-ab-{stamp}"
    jsonl_path = out_base.with_suffix(".jsonl")
    json_path = out_base.with_suffix(".json")
    md_path = out_base.with_suffix(".md")
    jsonl_path.parent.mkdir(parents=True, exist_ok=True)

    memory = CaseMemory(args.memory_dir)
    seed_summary = seed_from_runs(
        memory,
        runs_path=Path(args.runs),
        replay_path=Path(args.replay),
        arm=args.seed_arm,
        round_number=args.seed_round,
        reset=True,
    )
    cases_by_id = {case["case_id"]: case for case in memory.load_cases()}
    print(
        f"seeded {seed_summary['cases_written']} cases into {memory.directory} "
        f"({len(cases_by_id)} unique); scenarios={args.scenarios}",
        flush=True,
    )

    print("loading MCP tools and LLM...", flush=True)
    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    off_agent = DiagnosisAgent(llm, tools, GuardrailConfig(enabled=True, rag_enabled=True, memory_enabled=False))
    on_agent: DiagnosisAgent | None = None
    api_base: str | None = args.api_url.rstrip("/") if args.api_url else None
    api_proc: subprocess.Popen[bytes] | None = None
    api_handle: Any | None = None
    if args.on_arm_mode == "api":
        if not api_base:
            api_base = f"http://127.0.0.1:{args.api_port}"
            print(f"starting memory-enabled API on {api_base} (store {memory.directory})...", flush=True)
            api_proc, api_handle = start_api(
                memory.directory, args.api_port, len(cases_by_id), ROOT / "logs" / "memory-ab-api.log"
            )
            print(f"API ready: {http_json(api_base + '/healthz')}", flush=True)
        else:
            print(f"using existing API {api_base}: {http_json(api_base + '/healthz')}", flush=True)
    else:
        on_agent = DiagnosisAgent(
            llm,
            tools,
            GuardrailConfig(enabled=True, rag_enabled=True, memory_enabled=True),
            memory=memory,
        )

    # Start from a clean slate for the selected manifests only (never delete the
    # whole faults namespace: other workstreams use pending-cpu there).
    c.kubectl("apply", "-f", "faults/namespace.yaml", check=True)
    for scenario in scenarios:
        if scenario.get("manifest"):
            c.kubectl("delete", "-f", scenario["manifest"], "--ignore-not-found", "--wait=true")

    entries: list[dict[str, Any]] = []
    warm_state: dict[str, Any] = {}
    try:
        for scenario in scenarios:
            scenario_entries = await run_scenario(
                scenario,
                args,
                off_agent=off_agent,
                on_agent=on_agent,
                rubric=rubric,
                cases_by_id=cases_by_id,
                api_base=api_base,
                warm_state=warm_state,
            )
            entries.extend(scenario_entries)
            with jsonl_path.open("a", encoding="utf-8") as handle:
                for entry in scenario_entries:
                    handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
            await asyncio.sleep(2)
    finally:
        stop_process(api_proc, api_handle)
        for scenario in scenarios:
            if scenario.get("manifest"):
                c.kubectl("delete", "-f", scenario["manifest"], "--ignore-not-found", "--wait=true")

    report = {
        "kind": "memory A/B (live, small subset)",
        "generated_at": utc_now(),
        "model": os.getenv("LLM_MODEL", ""),
        "prompt_version": PROMPT_VERSION,
        "scenarios": [scenario["id"] for scenario in scenarios],
        "on_arm_mode": args.on_arm_mode,
        "memory": {
            "directory": str(memory.directory),
            "seed": {k: v for k, v in seed_summary.items() if k not in {"cases", "stats"}},
            "record_during_ab": False,
            "on_arm_config": {
                "AGENT_MEMORY_ENABLED": "true",
                "AGENT_MEMORY_RECORD": "false",
                "api_url": api_base,
            },
            "warmup": warm_state,
        },
        "summary": summarize(entries),
        "tasks": entries,
    }
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    write_markdown(report, md_path)
    print(json.dumps(report["summary"], ensure_ascii=False, indent=2), flush=True)
    print(f"wrote {json_path}\nwrote {jsonl_path}\nwrote {md_path}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
