"""Bearer-token authentication for the EDAP FastMCP HTTP server.

The MCP endpoint is read-only, but it exposes runbook retrieval plus a gRPC
bridge to the tool-service and the cluster Prometheus. On a shared host or in
a cluster it must not be an unauthenticated open proxy. This module adds a
small, dependency-free (ASGI-only) bearer-token gate:

* ``MCP_AUTH_TOKEN`` set (non-empty after stripping) -> every HTTP request to
  the MCP app must carry ``Authorization: Bearer <token>``. Missing, malformed
  or wrong credentials get ``401 Unauthorized`` with ``WWW-Authenticate: Bearer``
  before the MCP protocol handler (initialize, tools/list, tools/call,
  resources/*, prompts/*) or any tool code runs.
* ``MCP_AUTH_TOKEN`` unset/empty -> the middleware is not installed and the
  server behaves exactly as before (local development mode, documented in
  docs/mcp-hardening.md).
* Comparison uses :func:`hmac.compare_digest` over UTF-8 bytes so token checks
  do not leak timing information. The token is never logged, echoed, or put in
  an error body; only the *presence* of the env var is logged.

OAuth 2.1 / MCP authorization-provider integration is intentionally out of
scope for this gate; see docs/mcp-hardening.md for the future design. This is
a shared bearer token, not per-user authorization: the MCP endpoint remains
read-only and the agent's write path is the executor approval state machine.
"""
from __future__ import annotations

import hmac
import logging
import os
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger("edap.mcp_auth")

#: Environment variable holding the shared bearer token.
ENV_AUTH_TOKEN = "MCP_AUTH_TOKEN"

#: Tokens shorter than this only trigger a warning (they still work, so local
#: smoke tests stay easy); production tokens should be >= 32 random bytes.
MIN_RECOMMENDED_TOKEN_LENGTH = 16

_BEARER_SCHEME = "bearer"


def auth_token_from_env() -> str | None:
    """Return the configured bearer token, or ``None`` when auth is disabled.

    An empty/whitespace-only value is treated exactly like an unset variable:
    the local development mode. The value itself is never logged.
    """
    token = os.getenv(ENV_AUTH_TOKEN, "").strip()
    if not token:
        return None
    if len(token) < MIN_RECOMMENDED_TOKEN_LENGTH:
        logger.warning(
            "%s is set but shorter than %d characters; use a long random token "
            "for shared or production deployments (value not logged).",
            ENV_AUTH_TOKEN,
            MIN_RECOMMENDED_TOKEN_LENGTH,
        )
    return token


def bearer_header_from_env() -> dict[str, str]:
    """Build the ``Authorization`` header for MCP clients (agent/direct clients).

    Returns an empty dict when ``MCP_AUTH_TOKEN`` is unset so callers can pass
    the result straight into an HTTP client's headers.
    """
    token = auth_token_from_env()
    if token is None:
        return {}
    return {"Authorization": f"Bearer {token}"}


def parse_bearer(header: str | None) -> str | None:
    """Extract the token from an ``Authorization: Bearer <token>`` header."""
    if not header:
        return None
    parts = header.strip().split(None, 1)
    if len(parts) != 2 or parts[0].lower() != _BEARER_SCHEME:
        return None
    candidate = parts[1].strip()
    return candidate or None


def is_authorized(authorization_header: str | None, expected_token: str) -> bool:
    """Constant-time check of an ``Authorization`` header against the token.

    An empty ``expected_token`` means auth is disabled and everything is
    allowed; callers normally only install the middleware when a token is set.
    """
    if not expected_token:
        return True
    candidate = parse_bearer(authorization_header)
    if candidate is None:
        return False
    return hmac.compare_digest(
        candidate.encode("utf-8"), expected_token.encode("utf-8")
    )


def _headers_from_scope(scope: Mapping[str, Any]) -> dict[str, str]:
    """Lower-case the ASGI header list (latin-1 is what ASGI guarantees)."""
    headers: dict[str, str] = {}
    for raw_key, raw_value in scope.get("headers") or []:
        try:
            key = raw_key.decode("latin-1").lower()
            value = raw_value.decode("latin-1")
        except (AttributeError, UnicodeDecodeError):  # pragma: no cover - malformed ASGI
            continue
        headers[key] = value
    return headers


class BearerAuthMiddleware:
    """Pure ASGI middleware that rejects unauthenticated HTTP requests.

    Pure ASGI (rather than ``BaseHTTPMiddleware``) keeps streaming responses
    (Streamable HTTP / SSE) untouched: the wrapped app still sends every chunk
    through the same ``send`` callable. Non-HTTP scopes (lifespan, websocket)
    pass through unchanged.
    """

    def __init__(self, app: Any, *, token: str, realm: str = "edap-mcp") -> None:
        if not token:
            raise ValueError("BearerAuthMiddleware requires a non-empty token")
        self.app = app
        self._token = token
        self._realm = realm

    def _unauthorized_headers(self) -> dict[str, str]:
        return {
            "WWW-Authenticate": f'Bearer realm="{self._realm}"',
            "Cache-Control": "no-store",
        }

    async def __call__(self, scope: Mapping[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        authorization = _headers_from_scope(scope).get("authorization")
        if is_authorized(authorization, self._token):
            await self.app(scope, receive, send)
            return

        # 401 before the MCP handler, tool code, resource reads or prompts run.
        from starlette.responses import JSONResponse

        response = JSONResponse(
            {
                "error": "unauthorized",
                "detail": "Missing or invalid bearer token.",
            },
            status_code=401,
            headers=self._unauthorized_headers(),
        )
        await response(scope, receive, send)


def auth_middleware_from_env() -> list[Any] | None:
    """Return Starlette middleware for ``mcp.run``/``http_app`` or ``None``.

    ``None`` (auth disabled) keeps the historical local behaviour; the caller
    logs a warning so an open endpoint is never silent.
    """
    token = auth_token_from_env()
    if token is None:
        return None
    from starlette.middleware import Middleware

    return [Middleware(BearerAuthMiddleware, token=token)]


def auth_mode() -> str:
    """Human-readable auth mode for startup logs and smoke scripts (no token)."""
    return "bearer" if auth_token_from_env() is not None else "none"
