"""Unit tests for MCP bearer-token authentication and the agent's auth header.

Live 401/200 evidence against a real auth-enabled MCP instance is produced by
``scripts/mcp_smoke.py`` (see docs/mcp-hardening.md); these tests stay hermetic.
"""
from __future__ import annotations

import logging
from typing import Any, ClassVar

import pytest
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from edap import mcp_auth
from edap.mcp_auth import (
    ENV_AUTH_TOKEN,
    BearerAuthMiddleware,
    auth_middleware_from_env,
    auth_mode,
    auth_token_from_env,
    bearer_header_from_env,
    is_authorized,
    parse_bearer,
)

TOKEN = "test-token-0123456789abcdef"


# ── header parsing / constant-time comparison ────────────────────────────────


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        (f"Bearer {TOKEN}", TOKEN),
        (f"bearer {TOKEN}", TOKEN),
        (f"  Bearer   {TOKEN}  ", TOKEN),
        (f"BEARER {TOKEN}", TOKEN),
        ("Bearer", None),
        ("Bearer   ", None),
        (f"Basic {TOKEN}", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_bearer(header: str | None, expected: str | None) -> None:
    assert parse_bearer(header) == expected


def test_is_authorized_accepts_only_the_configured_token() -> None:
    assert is_authorized(f"Bearer {TOKEN}", TOKEN) is True
    assert is_authorized(f"bearer {TOKEN}", TOKEN) is True
    assert is_authorized(f"Bearer {TOKEN}x", TOKEN) is False
    assert is_authorized(f"Bearer {TOKEN[:-1]}", TOKEN) is False
    assert is_authorized(f"Basic {TOKEN}", TOKEN) is False
    assert is_authorized(None, TOKEN) is False
    # Empty expected token means "auth disabled" (the historical local mode).
    assert is_authorized(None, "") is True
    assert is_authorized("anything", "") is True


def test_is_authorized_uses_constant_time_compare(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[bytes, bytes]] = []
    real_compare = mcp_auth.hmac.compare_digest

    def spy(left: Any, right: Any) -> bool:
        calls.append((left, right))
        return real_compare(left, right)

    monkeypatch.setattr(mcp_auth.hmac, "compare_digest", spy)
    assert is_authorized(f"Bearer {TOKEN}", TOKEN) is True
    assert is_authorized(f"Bearer {TOKEN[:-1]}", TOKEN) is False
    assert len(calls) == 2
    assert all(isinstance(left, bytes) and isinstance(right, bytes) for left, right in calls)


# ── environment handling (token never printed / logged) ──────────────────────


def test_token_unset_or_blank_keeps_local_open_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENV_AUTH_TOKEN, raising=False)
    assert auth_token_from_env() is None
    assert bearer_header_from_env() == {}
    assert auth_middleware_from_env() is None
    assert auth_mode() == "none"

    monkeypatch.setenv(ENV_AUTH_TOKEN, "   ")
    assert auth_token_from_env() is None
    assert auth_middleware_from_env() is None
    assert auth_mode() == "none"


def test_token_from_env_builds_header_and_middleware(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ENV_AUTH_TOKEN, f"  {TOKEN}  ")
    assert auth_token_from_env() == TOKEN
    assert bearer_header_from_env() == {"Authorization": f"Bearer {TOKEN}"}
    middleware = auth_middleware_from_env()
    assert middleware is not None and len(middleware) == 1
    assert auth_mode() == "bearer"


def test_token_is_never_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv(ENV_AUTH_TOKEN, TOKEN)
    with caplog.at_level(logging.DEBUG, logger="edap.mcp_auth"):
        assert auth_token_from_env() == TOKEN
        assert bearer_header_from_env() == {"Authorization": f"Bearer {TOKEN}"}
        auth_middleware_from_env()
        auth_mode()
    assert TOKEN not in caplog.text


def test_short_token_warns_without_revealing_it(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    secret = "abc123xyz"
    monkeypatch.setenv(ENV_AUTH_TOKEN, secret)
    with caplog.at_level(logging.WARNING, logger="edap.mcp_auth"):
        assert auth_token_from_env() == secret
    assert "shorter than" in caplog.text
    assert secret not in caplog.text


# ── ASGI middleware behaviour ────────────────────────────────────────────────


def _guarded_app() -> tuple[Starlette, dict[str, int]]:
    calls = {"count": 0}

    async def ok(_request: Any) -> JSONResponse:
        calls["count"] += 1
        return JSONResponse({"ok": True})

    app = Starlette(
        routes=[Route("/mcp", ok, methods=["GET", "POST", "DELETE"])],
        middleware=[Middleware(BearerAuthMiddleware, token=TOKEN)],
    )
    return app, calls


@pytest.mark.parametrize("method", ["GET", "POST", "DELETE"])
def test_missing_or_wrong_token_is_rejected_with_401(method: str) -> None:
    app, calls = _guarded_app()
    client = TestClient(app)

    for headers in (
        {},
        {"Authorization": "Bearer wrong-token"},
        {"Authorization": f"Basic {TOKEN}"},
        {"Authorization": "Bearer"},
    ):
        response = client.request(method, "/mcp", headers=headers)
        assert response.status_code == 401, headers
        body = response.json()
        assert body["error"] == "unauthorized"
        assert "token" in body["detail"].lower()
        assert TOKEN not in response.text
        assert TOKEN not in str(response.headers)
        assert response.headers["www-authenticate"].startswith("Bearer ")
        assert response.headers["cache-control"] == "no-store"
    assert calls["count"] == 0, "handler must not run for unauthenticated requests"


@pytest.mark.parametrize("method", ["GET", "POST", "DELETE"])
def test_valid_bearer_token_reaches_the_app(method: str) -> None:
    app, calls = _guarded_app()
    client = TestClient(app)
    response = client.request(method, "/mcp", headers={"Authorization": f"Bearer {TOKEN}"})
    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert calls["count"] == 1


def test_non_http_scopes_pass_through() -> None:
    """Lifespan/websocket scopes must not be blocked by the HTTP auth gate."""

    class App:
        async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
            scope["seen"] = True

    middleware = BearerAuthMiddleware(App(), token=TOKEN)
    import asyncio

    scope = {"type": "lifespan"}
    asyncio.run(middleware(scope, None, None))
    assert scope.get("seen") is True


def test_fastmcp_http_endpoint_rejects_unauthenticated_before_protocol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The real FastMCP Streamable HTTP app returns 401 before initialize runs."""
    from edap import mcp_server

    app = mcp_server.mcp.http_app(
        middleware=[Middleware(BearerAuthMiddleware, token=TOKEN)]
    )
    client = TestClient(app, raise_server_exceptions=False)
    initialize = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "unit-test", "version": "0"},
        },
    }
    headers = {
        "Accept": "application/json, text/event-stream",
        "Content-Type": "application/json",
    }
    denied = client.post("/mcp", json=initialize, headers=headers)
    assert denied.status_code == 401
    assert denied.json()["error"] == "unauthorized"
    # With the token the auth gate lets the request through to the MCP handler
    # (no lifespan/session manager is running here, so anything but 401 is fine).
    allowed = client.post(
        "/mcp", json=initialize, headers={**headers, "Authorization": f"Bearer {TOKEN}"}
    )
    assert allowed.status_code != 401


# ── agent client sends the bearer header (load_mcp_tools) ────────────────────


class _FakeMultiServerMCPClient:
    instances: ClassVar[list[_FakeMultiServerMCPClient]] = []

    def __init__(self, connections: dict[str, Any], **kwargs: Any) -> None:
        self.connections = connections
        self.kwargs = kwargs
        _FakeMultiServerMCPClient.instances.append(self)

    async def get_tools(self) -> list[Any]:
        return ["tool-a", "tool-b"]


@pytest.mark.asyncio
async def test_load_mcp_tools_sends_bearer_header_when_token_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import langchain_mcp_adapters.client as adapter_client

    from edap.agent import _MCPTraceparentInterceptor, load_mcp_tools

    _FakeMultiServerMCPClient.instances.clear()
    monkeypatch.setattr(adapter_client, "MultiServerMCPClient", _FakeMultiServerMCPClient)
    monkeypatch.setenv(ENV_AUTH_TOKEN, TOKEN)
    monkeypatch.setenv("MCP_URL", "http://127.0.0.1:18069/mcp")

    tools = await load_mcp_tools()
    assert tools == ["tool-a", "tool-b"]
    client = _FakeMultiServerMCPClient.instances[-1]
    connection = client.connections["edap-tools"]
    assert connection["url"] == "http://127.0.0.1:18069/mcp"
    assert connection["headers"] == {"Authorization": f"Bearer {TOKEN}"}
    assert any(isinstance(item, _MCPTraceparentInterceptor) for item in client.kwargs["tool_interceptors"])


@pytest.mark.asyncio
async def test_load_mcp_tools_omits_auth_header_when_token_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import langchain_mcp_adapters.client as adapter_client

    from edap import agent as agent_module
    from edap.agent import load_mcp_tools

    _FakeMultiServerMCPClient.instances.clear()
    monkeypatch.setattr(adapter_client, "MultiServerMCPClient", _FakeMultiServerMCPClient)
    # The repo-root .env may now carry a real MCP_AUTH_TOKEN (shared instance);
    # make load_env a no-op so this test really exercises the unset/blank path.
    monkeypatch.setattr(agent_module, "load_env", lambda: None)
    monkeypatch.delenv(ENV_AUTH_TOKEN, raising=False)
    monkeypatch.setenv("MCP_URL", "http://127.0.0.1:18065/mcp")

    await load_mcp_tools()
    client = _FakeMultiServerMCPClient.instances[-1]
    connection = client.connections["edap-tools"]
    assert "headers" not in connection
