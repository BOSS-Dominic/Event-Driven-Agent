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

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from edap import telemetry
from edap.agent import DiagnosisAgent, create_agent_from_env
from edap.schemas import Diagnosis

logger = logging.getLogger("edap.api")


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


class HealthResponse(BaseModel):
    status: str
    agent_ready: bool
    model: str


async def _default_agent_factory() -> DiagnosisAgent:
    return await create_agent_from_env()


def create_app(
    agent: DiagnosisAgent | None = None,
    agent_factory: AgentFactory | None = None,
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
        return HealthResponse(
            status="ok",
            agent_ready=app.state.agent is not None,
            model=os.getenv("LLM_MODEL", ""),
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
        return DiagnoseResponse(
            diagnosis=result.diagnosis,
            tool_log=result.tool_log,
            step_count=result.step_count,
        )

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
