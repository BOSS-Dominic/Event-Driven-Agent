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

from edap.agent import DiagnosisAgent, GuardrailConfig, build_llm_from_env, load_mcp_tools
from edap.schemas import Diagnosis

logger = logging.getLogger("edap.api")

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
    tools = await load_mcp_tools()
    llm = build_llm_from_env()
    return DiagnosisAgent(llm, tools, GuardrailConfig.from_env())


def create_app(
    agent: DiagnosisAgent | None = None,
    agent_factory: AgentFactory | None = None,
) -> FastAPI:
    app = FastAPI(title="EDAP Agent API", version="0.1.0")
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
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
    import uvicorn

    uvicorn.run(
        "edap.api:app",
        host=os.getenv("AGENT_API_HOST", "0.0.0.0"),
        port=int(os.getenv("AGENT_API_PORT", "18066")),
        reload=False,
    )


if __name__ == "__main__":
    main()
