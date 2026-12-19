"""Capacity-planning scenario (not part of the 16 fault scenarios).

Requests a capacity plan for 30 QPS at 300 tokens/request, 20% headroom, with a
KV-cache constraint (40 GB needed, 16 GB per replica), using the measured
per-replica throughput from the real benchmark report (14,427.8 tok/s). The
expected answer is 3 replicas (KV-cache bound) and "current 1 is below".

Run:
    .venv\\Scripts\\python -m eval.capacity_plan
"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.agent import PROMPT_VERSION, DiagnosisAgent, GuardrailConfig, build_llm_from_env, load_mcp_tools
from edap.env import load_env
from eval import common as c

USER_REQUEST = (
    "Capacity planning request: plan for 30 QPS at 300 tokens/request with 20% headroom. "
    "The measured per-replica throughput is 14,427.8 tokens/s from "
    "reports/vllm/rtx5070ti-qwen1.5b-2026-10-29.md. KV cache needed is 40 GB, "
    "16 GB per replica. Current deployment has 1 replica. How many replicas are "
    "required and what is the bottleneck?"
)


def build_incident() -> dict[str, Any]:
    real = c.read_json(c.ROOT / "scripts" / "examples" / "incident-pod-pending.json")
    incident = json.loads(json.dumps(real))
    incident["incident_id"] = "capacity-plan-001"
    incident["type"] = "capacity_plan"
    incident["fingerprint"] = "capacity-plan-001"
    incident["severity"] = "P3"
    incident["user_request"] = USER_REQUEST
    incident["window_start"] = incident["window_end"] = "2026-12-19T11:00:00Z"
    incident["event"]["type"] = "capacity_plan"
    incident["event"]["event_id"] = "capacity-plan-001"
    incident["event"]["fingerprint"] = "capacity-plan-001"
    incident["event"]["payload"] = {
        "alertname": "CapacityPlanningRequest",
        "labels": {"namespace": "capacity-planning", "severity": "info"},
        "annotations": {"summary": "Capacity plan request", "description": USER_REQUEST},
    }
    return incident


async def main() -> None:
    load_env()
    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    agent = DiagnosisAgent(llm, tools, GuardrailConfig(enabled=True, rag_enabled=True))
    incident = build_incident()
    result = await agent.diagnose(incident)
    diagnosis = result.diagnosis.model_dump()
    text = " ".join(
        str(diagnosis.get(key, "")) for key in ("root_cause", "suggestion", "summary")
    ).lower()
    tools_used = [entry.get("tool") for entry in result.tool_log]
    calc_events = [
        entry for entry in result.tool_log if entry.get("tool") == "calculate_capacity"
    ]
    calc_text = json.dumps(calc_events, ensure_ascii=False)
    checks = {
        "calculate_capacity_used": "calculate_capacity" in tools_used,
        "recommendation_3_replicas": (
            "3 replica" in text
            or "three replica" in text
            or "replicas\": 3" in calc_text.replace(" ", "")
            or '"replicas": 3' in calc_text
            or "recommended_replicas\": 3" in calc_text.replace(" ", "")
        ),
        "mentions_kv_cache_bottleneck": any(
            phrase in text for phrase in ("kv cache", "kv-cache", "kv_cache")
        ),
        "cites_benchmark": any(
            phrase in text
            for phrase in ("14,427.8", "14427.8", "46.1", "benchmark", "reports/vllm")
        ),
        "cites_runbook": any(
            "capacity-planning" in str(entry.get("source", "")) or "capacity-planning" in str(entry.get("result", ""))
            for entry in result.tool_log
        )
        or "capacity-planning" in text,
        "current_1_below": any(
            phrase in text for phrase in ("current", "1 replica", "below", "scale up")
        ),
    }
    record = {
        "scenario": "capacity_plan",
        "request": USER_REQUEST,
        "prompt_version": PROMPT_VERSION,
        "diagnosis": diagnosis,
        "checks": checks,
        "tool_log": result.tool_log,
        "step_count": result.step_count,
        "llm_calls": result.step_count + 1,
        "completed_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    }
    out = c.EVAL_DIR / "results" / "capacity_plan.json"
    c.write_json(out, record)
    print(json.dumps({"checks": checks, "root_cause": diagnosis.get("root_cause"), "suggestion": diagnosis.get("suggestion"), "actions": diagnosis.get("actions")}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
