"""Prompt-19.2 live smoke: 16 scenarios x 1 round x RAG-on/aggregation-on.

Why: the main 192-task E2 evaluation was produced with prompt ``2026-12-19.1``.
Prompt ``2026-12-19.2`` adds structured remediation fields, similar-case memory
injection and the citation-validation tool. This script re-checks the current
prompt on the same 16 real fault scenarios with one task per scenario
(RAG-on, aggregation-on): 16 live tasks, 16 diagnoses.

It deliberately reuses the real live design of ``eval.live_eval``: each fault
is triggered, the real alert reaches the gateway/aggregator, raw events are
captured and replayed through the real aggregator, and the agent diagnoses
while the fault is still active; cleanup happens per scenario. It writes to
``eval/results/p2-smoke-2026-12-20/`` and ``eval/data/p2/`` so the archived E2
artifacts are never modified.

Run (normal stack + MCP auth + vLLM + fault-http up):
    .venv\\Scripts\\python -m eval.p2_smoke
    .venv\\Scripts\\python -m eval.p2_smoke --only pending-01 crashloop-01
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
import traceback
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

from edap.agent import PROMPT_VERSION, DiagnosisAgent, GuardrailConfig, build_llm_from_env, load_mcp_tools
from edap.env import load_env
from eval import common as c
from eval.capture import ScenarioRun
from eval.live_eval import align_to_window, initial_clean
from eval.replay import run_arm
from eval.run_agent_eval import ARMS, run_task
from eval.score import score_task, summarize

OUT_DIR = c.EVAL_DIR / "results" / "p2-smoke-2026-12-20"
P2_CAPTURE = c.DATA_DIR / "p2" / "capture"
P2_LIVE = c.DATA_DIR / "p2" / "live"
ARM = ARMS[0]  # agg_on_rag_on


def _iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


async def run_one(
    scenario: dict[str, Any],
    agent: DiagnosisAgent,
    semaphore: asyncio.Semaphore,
) -> tuple[dict[str, Any] | None, int, dict[str, Any]]:
    sid = scenario["id"]
    run = ScenarioRun(scenario, P2_CAPTURE / sid)
    meta: dict[str, Any] = {"scenario_id": sid, "ok": False}
    started = time.monotonic()
    try:
        await align_to_window()
        print(f"[p2:{sid}] trigger={scenario['trigger']} alert={scenario['expected_alert']}", flush=True)
        await run.trigger()
        await run.capture(c.now_utc() - timedelta(seconds=3))
        events = run.captured["raw_events"]
        fingerprint = run.captured["fingerprint"]
        print(f"[p2:{sid}] captured {len(events)} raw events; replaying through real aggregator", flush=True)
        event_ids = {event["event_id"]: sid for event in events}
        on_data = await run_arm("on", events, event_ids, {fingerprint: sid}, {sid: len(events)})
        on_incidents = on_data["scenarios"].get(sid, [])
        if not on_incidents:
            raise RuntimeError("aggregation-on replay produced no incident")
        P2_LIVE.mkdir(parents=True, exist_ok=True)
        c.write_json(
            P2_LIVE / sid / "incidents_on.json",
            {"scenario_id": sid, "raw_event_count": len(events), "incidents": on_incidents},
        )
        print(f"[p2:{sid}] diagnosis with prompt {PROMPT_VERSION} ...", flush=True)
        record = await run_task(agent, ARM, sid, 1, [on_incidents[0]], semaphore)
        meta.update({"ok": True, "raw_events": len(events), "incident_id": on_incidents[0].get("incident_id"), "llm_calls": record.get("llm_calls")})
        print(f"[p2:{sid}] done in {time.monotonic() - started:.1f}s", flush=True)
        return record, len(events), meta
    except Exception as exc:  # noqa: BLE001 - record and continue
        meta["error"] = f"{type(exc).__name__}: {exc}"
        meta["elapsed_seconds"] = round(time.monotonic() - started, 2)
        print(f"[p2:{sid}] ERROR {meta['error']}", flush=True)
        traceback.print_exc()
        return None, 0, meta
    finally:
        try:
            await run.cleanup()
        except Exception as exc:  # noqa: BLE001
            meta["cleanup_error"] = f"{type(exc).__name__}: {exc}"
            print(f"[p2:{sid}] CLEANUP ERROR {exc}", flush=True)


def _summary_md(payload: dict[str, Any]) -> str:
    s = payload.get("arm_summary", {})
    lines = [
        f"# Prompt {payload['prompt_version']} live smoke — 16 scenarios × 1 round × RAG-on/agg-on",
        "",
        f"Generated {payload['generated_at']}; design: live per-scenario (fault active during diagnosis), "
        "raw events replayed through the real aggregator, one task per scenario. This is a **prompt-change smoke check**, "
        "not a replacement for the 192-task E2 evaluation (which used prompt `2026-12-19.1`).",
        "",
        f"- scenarios ok: {payload.get('scenarios_ok')}/{payload.get('scenarios_requested')}",
        f"- tasks: {s.get('tasks')}  |  root-cause accuracy: {s.get('root_cause_accuracy')}  |  evidence-all: {s.get('evidence_all_rate')}  |  citation hit: {s.get('citation_hit_rate')}",
        f"- tool-exact: {s.get('tool_exact_accuracy')}  |  mean tool recall: {s.get('mean_tool_recall')}  |  avg LLM calls/task: {s.get('avg_llm_calls_per_task')}  |  avg steps: {s.get('avg_steps')}",
        "",
        "| Scenario | Status | Root cause | Citation | Tool exact | Mean tool recall | LLM calls | Elapsed s |",
        "|---|---|---|---|---|---:|---:|---:|",
    ]
    for row in payload.get("rows", []):
        lines.append(
            f"| {row.get('scenario_id')} | {row.get('status') or row.get('error')} | "
            f"{'yes' if row.get('root_cause_correct') else 'NO'} | {'yes' if row.get('citation_hit') else 'no'} | "
            f"{'yes' if row.get('tool_exact') else 'no'} | {row.get('tool_recall')} | {row.get('first_incident_llm_calls')} | {row.get('elapsed_seconds')} |"
        )
    errs = payload.get("errors") or []
    if errs:
        lines += ["", "## Errors", ""] + [f"- {e}" for e in errs]
    lines += [
        "",
        "Caveats: one round per scenario (no stability/repeat measurement); RAG-on/aggregation-on only; "
        "temperature 0; deterministic keyword rubric; prompt smoke uses the same real runbooks and live cluster; "
        "see `docs/eval-results-p2.md`.",
    ]
    return "\n".join(lines) + "\n"


async def main() -> None:
    parser = argparse.ArgumentParser(description="Prompt-19.2 live smoke (16 scenarios, RAG-on/agg-on)")
    parser.add_argument("--only", nargs="*", default=None)
    parser.add_argument("--out-dir", default=str(OUT_DIR))
    args = parser.parse_args()
    load_env()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    scenarios = c.load_scenarios()["scenarios"]
    selected = [s for s in scenarios if args.only is None or s["id"] in args.only]
    if not selected:
        raise SystemExit("no scenarios selected")

    started = _iso()
    initial_clean()
    await asyncio.sleep(3)

    # vLLM/fault-http availability: skip affected scenarios with an explicit error
    # instead of burning the capture timeout.
    vllm_ok = True
    try:
        with urllib.request.urlopen("http://127.0.0.1:18080/health", timeout=3) as resp:
            vllm_ok = resp.status == 200
    except Exception as exc:  # noqa: BLE001
        vllm_ok = False
        print(f"WARNING: vLLM not ready: {exc}", flush=True)
    fh_ok = True
    try:
        with urllib.request.urlopen(f"{c.FAULT_HTTP_URL}/healthz", timeout=3) as resp:
            fh_ok = resp.status == 200
    except Exception as exc:  # noqa: BLE001
        fh_ok = False
        print(f"WARNING: fault-http not ready: {exc}", flush=True)

    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    agent = DiagnosisAgent(llm, tools, GuardrailConfig(enabled=True, rag_enabled=True))
    semaphore = asyncio.Semaphore(1)

    records: list[dict[str, Any]] = []
    raw_counts: dict[str, int] = {}
    metas: list[dict[str, Any]] = []
    errors: list[str] = []
    for scenario in selected:
        sid = scenario["id"]
        trigger = scenario.get("trigger", "")
        if trigger.startswith("vllm_") and not vllm_ok:
            metas.append({"scenario_id": sid, "ok": False, "error": "vllm not ready"})
            errors.append(f"{sid}: vllm not ready")
            continue
        if trigger.startswith("fault_http_") and not fh_ok:
            metas.append({"scenario_id": sid, "ok": False, "error": "fault-http not ready"})
            errors.append(f"{sid}: fault-http not ready")
            continue
        record, raw_count, meta = await run_one(scenario, agent, semaphore)
        metas.append(meta)
        raw_counts[sid] = raw_count
        if record is not None:
            records.append(record)
            (out_dir / f"run-{sid}.json").write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
        if meta.get("error"):
            errors.append(f"{sid}: {meta['error']}")

    (out_dir / "agent_runs.jsonl").write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in records) + ("\n" if records else ""), encoding="utf-8"
    )
    all_scenarios = c.scenario_by_id()
    rubric = yaml.safe_load((c.EVAL_DIR / "rubric.yaml").read_text(encoding="utf-8"))
    rows = [score_task(task, all_scenarios, rubric, raw_counts) for task in records]
    summary = summarize(rows)
    arm_summary = summary.get(ARM["name"], {})
    payload: dict[str, Any] = {
        "kind": "prompt-19.2 live smoke (16 scenarios x 1 round x RAG-on/agg-on)",
        "prompt_version": PROMPT_VERSION,
        "model": os.getenv("LLM_MODEL", ""),
        "generated_at": started,
        "completed_at": _iso(),
        "scenarios_requested": len(selected),
        "scenarios_ok": sum(1 for m in metas if m.get("ok")),
        "raw_event_counts": raw_counts,
        "rows": rows,
        "summary": summary,
        "arm_summary": arm_summary,
        "errors": errors,
        "scenario_meta": metas,
        "design": "real fault active during diagnosis; raw events replayed through the real aggregator (window=300); one task/scenario; RAG on; aggregation on",
        "note": "Prompt-change smoke only; E2 192-task evaluation used prompt 2026-12-19.1 and is archived unchanged.",
    }
    (out_dir / "summary.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (out_dir / "task_scores.jsonl").write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + ("\n" if rows else ""), encoding="utf-8"
    )
    (out_dir / "summary.md").write_text(_summary_md(payload), encoding="utf-8")
    print(json.dumps({"scenarios_ok": payload["scenarios_ok"], "tasks": arm_summary.get("tasks"), "root_cause_accuracy": arm_summary.get("root_cause_accuracy"), "errors": errors}, ensure_ascii=False), flush=True)
    print(f"wrote {out_dir}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
