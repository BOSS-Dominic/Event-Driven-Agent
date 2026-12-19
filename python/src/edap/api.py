"""FastAPI surface for diagnosing one incident at a time.

The agent is created lazily on the first ``POST /diagnose`` so the service can
start (and report health) before an LLM endpoint or the MCP server is ready.
A missing LLM configuration returns 503 with an actionable error message.
"""
from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field, model_validator

from edap import telemetry
from edap.agent import PROMPT_VERSION, DiagnosisAgent, create_agent_from_env
from edap.case_memory import CaseMemory
from edap.schemas import Diagnosis

logger = logging.getLogger("edap.api")


def _env_true(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


class _TelemetryMiddleware:
    """Pure-ASGI HTTP server span middleware (no extra dependency).

    A pass-through when tracing is disabled. The incoming W3C ``traceparent``
    header is honoured as the parent; otherwise a new trace is started. Because
    this is ASGI-level middleware, the server span stays the current span while
    the route handler runs, so ``agent.diagnose`` becomes its child.
    """

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or not telemetry.is_enabled():
            await self.app(scope, receive, send)
            return

        headers = {
            key.decode("latin-1").lower(): value.decode("latin-1")
            for key, value in scope.get("headers", [])
        }
        method = str(scope.get("method", "GET"))
        path = str(scope.get("path", "/"))
        parent = telemetry.extract_http_context(headers)
        with telemetry.start_span(
            f"{method} {path}",
            kind="server",
            context=parent,
            attributes={
                "http.request.method": method,
                "http.route": path,
                "url.path": path,
            },
        ) as span:
            status = {"code": 500}

            async def send_with_status(message: dict[str, Any]) -> None:
                if message.get("type") == "http.response.start":
                    status["code"] = int(message.get("status", 200))
                await send(message)

            try:
                await self.app(scope, receive, send_with_status)
            except Exception as exc:
                telemetry.set_span_status(span, error=True, description=type(exc).__name__)
                raise
            else:
                telemetry.set_span_attributes(
                    span, {"http.response.status_code": status["code"]}
                )
                if status["code"] >= 500:
                    telemetry.set_span_status(
                        span, error=True, description=str(status["code"])
                    )

AgentFactory = Callable[[], Awaitable[DiagnosisAgent]]


class DiagnoseRequest(BaseModel):
    incident: dict[str, Any] = Field(description="Incident JSON from the aggregator")


class DiagnoseResponse(BaseModel):
    diagnosis: Diagnosis
    tool_log: list[dict[str, Any]]
    step_count: int
    # Memory traceability (empty when memory is disabled or nothing matched):
    # enabled, cases (case_id/score/type), context_chars and the bounded
    # "similar past cases" prompt section that was injected.
    memory: dict[str, Any] = Field(default_factory=dict)


class HealthResponse(BaseModel):
    status: str
    agent_ready: bool
    model: str
    memory_enabled: bool = False
    memory_dir: str = ""
    memory_cases: int = 0


class FeedbackRequest(BaseModel):
    """Executor/API feedback for one case.

    Tolerant: accepts either a single decision (approved/rejected/executed/
    verified/verification_failed/...) and/or explicit booleans, plus extra
    executor fields such as verification/execution_mode. Matched to a case by
    case_id, then action_id, then incident_id.
    """

    model_config = ConfigDict(extra="allow")

    case_id: str = ""
    incident_id: str = ""
    action_id: str = ""
    decision: str = ""
    approved: bool | None = None
    rejected: bool | None = None
    executed: bool | None = None
    failed: bool | None = None
    verified: bool | None = None
    execution_mode: str = ""
    verification: dict[str, Any] | str | None = None
    actor: str = ""
    note: str = ""
    source: str = "api"

    @model_validator(mode="after")
    def _needs_identity(self) -> FeedbackRequest:
        if not (self.case_id or self.incident_id or self.action_id):
            raise ValueError("one of case_id, incident_id or action_id is required")
        return self


class FeedbackResponse(BaseModel):
    ok: bool
    matched: int
    case_id: str = ""
    incident_id: str = ""
    action_id: str = ""
    outcome: dict[str, Any] = Field(default_factory=dict)
    feedback: dict[str, Any] = Field(default_factory=dict)
    reason: str = ""


async def _default_agent_factory() -> DiagnosisAgent:
    return await create_agent_from_env()


def create_app(
    agent: DiagnosisAgent | None = None,
    agent_factory: AgentFactory | None = None,
    memory: CaseMemory | None = None,
) -> FastAPI:
    # No-op unless OTEL_EXPORTER_OTLP_ENDPOINT is set. Safe to call even when
    # .env was loaded after this module was first imported.
    telemetry.setup_telemetry("edap-api")
    app = FastAPI(title="EDAP Agent API", version="0.1.0")
    app.add_middleware(_TelemetryMiddleware)
    app.state.agent = agent
    app.state.agent_factory = agent_factory or _default_agent_factory
    app.state.agent_lock = asyncio.Lock()
    app.state.agent_error: str | None = None
    # The feedback store is always available (POST /feedback does not need an
    # LLM/MCP); the agent's retrieval store is the same directory when
    # AGENT_MEMORY_ENABLED=true.
    app.state.memory = memory or CaseMemory.from_env()
    app.state.memory_enabled = _env_true("AGENT_MEMORY_ENABLED", False)
    app.state.record_cases = _env_true("AGENT_MEMORY_RECORD", True)

    async def get_agent() -> DiagnosisAgent:
        if app.state.agent is not None:
            return app.state.agent
        async with app.state.agent_lock:
            if app.state.agent is None:
                try:
                    app.state.agent = await app.state.agent_factory()
                    app.state.agent_error = None
                except Exception as exc:
                    app.state.agent_error = str(exc)
                    logger.exception("failed to initialise the diagnosis agent")
                    raise HTTPException(
                        status_code=503, detail=f"agent unavailable: {exc}"
                    ) from exc
        return app.state.agent

    @app.get("/healthz", response_model=HealthResponse)
    async def healthz() -> HealthResponse:
        try:
            cases = int(app.state.memory.stats().get("cases", 0))
        except Exception:  # noqa: BLE001 - health must not fail on a corrupt store
            cases = 0
        return HealthResponse(
            status="ok",
            agent_ready=app.state.agent is not None,
            model=os.getenv("LLM_MODEL", ""),
            memory_enabled=bool(app.state.memory_enabled),
            memory_dir=str(app.state.memory.directory),
            memory_cases=cases,
        )

    @app.post("/diagnose", response_model=DiagnoseResponse)
    async def diagnose(request: DiagnoseRequest) -> DiagnoseResponse:
        current_agent = await get_agent()
        try:
            result = await current_agent.diagnose(request.incident)
        except Exception as exc:
            logger.exception("diagnosis failed")
            raise HTTPException(
                status_code=500,
                detail=f"diagnosis failed: {type(exc).__name__}: {exc}",
            ) from exc
        # Record the case when memory is enabled for this agent (same behaviour
        # as the Kafka consumer), so API-driven runs also populate the store.
        if getattr(result, "memory_enabled", False) and app.state.record_cases:
            store = getattr(current_agent, "memory", None) or app.state.memory
            try:
                store.record_case(
                    request.incident,
                    result.diagnosis,
                    source="api",
                    outcome_state="proposed",
                    metadata={
                        "prompt_version": PROMPT_VERSION,
                        "model": os.getenv("LLM_MODEL", ""),
                        "correlated": bool(
                            isinstance(request.incident.get("correlation"), dict)
                        ),
                    },
                )
            except Exception:
                logger.exception("case memory write failed for API diagnosis")
        memory: dict[str, Any] = {}
        if getattr(result, "memory_enabled", False) or getattr(result, "memory_cases", None):
            memory = {
                "enabled": bool(getattr(result, "memory_enabled", False)),
                "cases": [
                    {
                        "case_id": case.get("case_id", ""),
                        "score": case.get("score"),
                        "type": case.get("type", ""),
                        "incident_id": case.get("incident_id", ""),
                    }
                    for case in (getattr(result, "memory_cases", []) or [])
                ],
                "context_chars": len(getattr(result, "memory_context", "") or ""),
                "context": getattr(result, "memory_context", "") or "",
            }
        return DiagnoseResponse(
            diagnosis=result.diagnosis,
            tool_log=result.tool_log,
            step_count=result.step_count,
            memory=memory,
        )

    @app.post("/feedback", response_model=FeedbackResponse)
    async def feedback(request: FeedbackRequest) -> FeedbackResponse:
        payload = request.model_dump(exclude_none=True)
        payload.setdefault("source", "api")
        try:
            result = app.state.memory.record_feedback(payload)
        except Exception as exc:
            logger.exception("feedback write failed")
            raise HTTPException(
                status_code=500,
                detail=f"feedback write failed: {type(exc).__name__}: {exc}",
            ) from exc
        if not result.get("ok"):
            raise HTTPException(
                status_code=404,
                detail={
                    "error": "no matching case",
                    "reason": result.get("reason", "no_matching_case"),
                    "incident_id": result.get("incident_id", ""),
                    "action_id": result.get("action_id", ""),
                    "case_id": result.get("case_id", ""),
                },
            )
        return FeedbackResponse(
            ok=True,
            matched=int(result.get("matched", 1)),
            case_id=str(result.get("case_id", "")),
            incident_id=str(result.get("incident_id", "")),
            action_id=str(result.get("action_id", "")),
            outcome=result.get("outcome") or {},
            feedback=result.get("feedback") or {},
        )

    @app.get("/memory/stats")
    async def memory_stats() -> dict[str, Any]:
        stats = app.state.memory.stats()
        stats["memory_enabled"] = bool(app.state.memory_enabled)
        return stats

    @app.get("/memory/cases")
    async def memory_cases(
        incident_id: str = Query(default=""),
        action_id: str = Query(default=""),
        case_id: str = Query(default=""),
        limit: int = Query(default=5, ge=1, le=50),
    ) -> dict[str, Any]:
        cases = app.state.memory.load_cases()
        if case_id:
            cases = [case for case in cases if case.get("case_id") == case_id]
        if action_id:
            cases = [case for case in cases if case.get("action_id") == action_id]
        if incident_id:
            cases = [
                case
                for case in cases
                if (case.get("incident") or {}).get("incident_id") == incident_id
            ]
        cases = cases[-limit:]
        return {"count": len(cases), "cases": cases}

    return app


app = create_app()


def main() -> None:
    from edap.env import load_env

    load_env()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    telemetry.setup_telemetry("edap-api")
    import uvicorn

    try:
        uvicorn.run(
            "edap.api:app",
            host=os.getenv("AGENT_API_HOST", "0.0.0.0"),
            port=int(os.getenv("AGENT_API_PORT", "18066")),
            reload=False,
        )
    finally:
        telemetry.shutdown_telemetry()


if __name__ == "__main__":
    main()
