"""FastAPI tests with an injected agent (no LLM or MCP needed)."""
from __future__ import annotations

from fastapi.testclient import TestClient

from edap.agent import DiagnosisResult
from edap.api import create_app
from edap.schemas import Diagnosis, Evidence


class FakeAgent:
    async def diagnose(self, incident: dict) -> DiagnosisResult:
        diagnosis = Diagnosis(
            status="diagnosed",
            root_cause="Insufficient CPU on the worker node",
            confidence=0.8,
            evidence=[Evidence(source="query_metrics", detail="Pending=4")],
            requires_approval=True,
            summary=f"handled {incident.get('incident_id', '')}",
        )
        return DiagnosisResult(
            diagnosis=diagnosis,
            tool_log=[{"step": 1, "tool": "query_metrics", "ok": True}],
            step_count=2,
            messages=[],
        )


def test_healthz_reports_agent_ready():
    client = TestClient(create_app(agent=FakeAgent()))  # type: ignore[arg-type]
    response = client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["agent_ready"] is True


def test_diagnose_returns_structured_result():
    client = TestClient(create_app(agent=FakeAgent()))  # type: ignore[arg-type]
    response = client.post(
        "/diagnose", json={"incident": {"incident_id": "inc-1", "type": "pod_pending"}}
    )
    assert response.status_code == 200
    body = response.json()
    assert body["diagnosis"]["status"] == "diagnosed"
    assert body["diagnosis"]["root_cause"] == "Insufficient CPU on the worker node"
    assert body["diagnosis"]["evidence"][0]["detail"] == "Pending=4"
    assert body["tool_log"][0]["tool"] == "query_metrics"
    assert body["step_count"] == 2


def test_agent_initialisation_error_is_503():
    async def broken_factory():
        raise RuntimeError("LLM_API_KEY and LLM_MODEL must be set")

    client = TestClient(create_app(agent_factory=broken_factory))  # type: ignore[arg-type]
    response = client.post("/diagnose", json={"incident": {"type": "pod_pending"}})
    assert response.status_code == 503
    assert "LLM_API_KEY" in response.json()["detail"]


def test_agent_not_ready_before_first_request():
    async def factory():
        raise AssertionError("factory should not be called for /healthz")

    client = TestClient(create_app(agent_factory=factory))  # type: ignore[arg-type]
    response = client.get("/healthz")
    assert response.json()["agent_ready"] is False
