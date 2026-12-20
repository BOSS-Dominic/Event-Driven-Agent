# MCP hardening (P1-G): bearer auth, runbook resources, prompts, trace propagation, client compatibility

Status: **implemented and live-verified on 2026-12-20** against the host stack
(FastMCP 3.4.16 / `mcp` 1.30.0 / `langchain-mcp-adapters` 0.3.2 / Python 3.10.11,
Tempo `:3200`, gRPC tool-service `:50051`, kind cluster). The shared MCP
instance `:18065` is now **auth-enabled** (`MCP_AUTH_TOKEN` from the gitignored
`.env`, tracing on) and the agent API `:18066` was restarted with the same
token; a real `/diagnose` and an end-to-end Tempo trace were captured. See
[Shared instance state](#shared-instance-state-2026-12-20-0906-utc).

This document covers the P1-G layer on top of the Day 3 baseline in
[mcp-acceptance.md](mcp-acceptance.md). The existing 8 read-only tools are
unchanged (names, arguments, schemas, results).

## Quick evidence

| What | Result | Evidence |
|---|---|---|
| Bearer auth on `:18069` | **16/16** raw HTTP checks: 8× 401 with no header (initialize, tools/list, tools/call, resources/list, resources/read, prompts/list, prompts/get, GET /mcp), 4× 401 wrong token, 401 Basic scheme, 401 empty Bearer, 200 valid initialize, 400 valid tools/list without session (past the gate) | [mcp-smoke-20261220T090049Z.json](../eval/results/mcp-smoke-20261220T090049Z.json) |
| Default unset / open local mode | `auth=none`; initialize 200, GET 400 (not 401); tools/resources/prompts all work; startup logs a warning | [mcp-smoke-20261220T090334Z.json](../eval/results/mcp-smoke-20261220T090334Z.json), [mcp-smoke-20261220T090824Z.json](../eval/results/mcp-smoke-20261220T090824Z.json) |
| Official `mcp` client on `:18069` | initialize ok; 8 tools; `search_runbook` → `runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU`; `validate_runbook_citations` all_valid; `calculate_capacity` → 15 replicas (gRPC); resources/list = 21; resources/read = 3,660 chars; prompts/list = 2; prompts/get real messages (1,142 / 1,031 chars) | same smoke JSON |
| `langchain-mcp-adapters` agent path on `:18069` | 8 tools; search + capacity OK; bearer header + traceparent interceptor verified | same smoke JSON |
| Trace `:18069` → Tempo | trace `e5dba8a21005d0a900ea8cd1ea81d3e7`, **15 spans**, 2 services; parent → MCP (meta + header) → gRPC client; resource + prompt spans; agent→MCP→gRPC; Go server span absent as expected | [mcp-trace-20261220T090252Z.json](../eval/results/mcp-trace-20261220T090252Z.json) |
| Shared `:18065` after restart | 16/16 auth checks; official client + adapter PASS; `/healthz` `agent_ready=true` | [mcp-smoke-20261220T090648Z.json](../eval/results/mcp-smoke-20261220T090648Z.json) |
| Shared `:18066` real `/diagnose` | HTTP 200 in 17.4 s; `diagnosed`, P2, confidence 0.9, `requires_approval=true`, 9 evidence items, 2 actions, **14/14 tool calls OK** (`search_runbook`, `k8s_describe`×2, `k8s_events`×2, `query_metrics`×9) | [mcp-diagnose-20261220T090800Z.json](../eval/results/mcp-diagnose-20261220T090800Z.json) |
| Agent → MCP → gRPC trace from that `/diagnose` | trace `a0b9f3fcc11abcfafab81e479bb58866`, **61 spans** (`edap-api` + `edap-mcp`); 14 `tool <name>` → 14 `mcp.tool.*` → 13 gRPC client spans; 0 Go spans | [mcp-diagnose-trace-20261220T090800Z.json](../eval/results/mcp-diagnose-trace-20261220T090800Z.json) |
| Unit tests / lint | 68 passed, 1 skipped (symlink privilege) for the 3 new MCP test files; full suite **204 passed, 45 skipped**; `ruff check python` clean | commands below |

## What changed

| File | Change |
|---|---|
| `python/src/edap/mcp_auth.py` (new) | `MCP_AUTH_TOKEN` env handling, constant-time Bearer comparison, pure-ASGI `BearerAuthMiddleware`, header helper for the agent, no token logging |
| `python/src/edap/mcp_server.py` | Installs the auth middleware in `run(...)`; tracing middleware (`mcp.tool.*`, `mcp.resource.read`, `mcp.prompt.*`); 20 runbook resources + `edap://runbooks` index; prompts `triage_incident` and `capacity_review`; startup logs auth/tracing mode |
| `python/src/edap/agent.py` | `load_mcp_tools()` sends `Authorization: Bearer $MCP_AUTH_TOKEN` via the adapter's connection `headers` and forwards the active W3C `traceparent` per tool call with a `langchain-mcp-adapters` interceptor (only MCP client/header/trace plumbing) |
| `scripts/mcp_start_auth_instance.ps1` (new) | Start/stop a standalone MCP instance on a chosen port with bearer auth and Tempo tracing; token from `-Token`/`-TokenFile`/env or generated under gitignored `logs/mcp/`; never prints the token; `-NoAuth` for local open-mode tests |
| `scripts/mcp_smoke.py` (new) | Reproducible live smoke: raw 401/200 checks, official `mcp` client (initialize/tools/search/validate/capacity/resources/prompts), langchain adapter path; writes `eval/results/mcp-smoke-*.json` |
| `scripts/mcp_trace_evidence.py` (new) | Writes a real parent trace to Tempo and verifies the MCP + gRPC span tree; writes `eval/results/mcp-trace-*.json` |
| `python/tests/test_mcp_auth.py`, `test_mcp_resources.py`, `test_mcp_trace.py` (new) | Hermetic unit tests for auth 401/200, constant-time compare, token non-leakage, agent header; resource registration/path safety/prompts/tool schema stability; trace parent extraction/meta-vs-header/agent interceptor/gRPC metadata/span hierarchy |
| `.env.example` | Documents `MCP_AUTH_TOKEN` (blank = local open mode), `MCP_RUNBOOKS_DIR`, MCP tracing env and Helm/`edap-secrets` wiring note |
| `eval/results/mcp-*` | Live evidence for the runs above |

No RAG modules, Go code, Helm chart/`values-prod.yaml`, `deploy/compose.yml`,
README/roadmap, alerts, executor files or other teammates' docs were edited.
`.env` was not edited by this task; the root agent added the shared token to the
gitignored `.env`. The work was committed by the root in `c2b6397` (MCP code,
tests, scripts, evidence and this doc).

## 1. Bearer authentication

### Model

`MCP_AUTH_TOKEN` is a shared bearer token for the MCP HTTP endpoint:

* **Set** (non-empty after `.strip()`): every HTTP request to the MCP app must
  carry `Authorization: Bearer <token>` — initialize, `tools/list`,
  `tools/call`, `resources/*`, `prompts/*` and GET/DELETE session requests.
  Missing, malformed, wrong-scheme or wrong tokens get **401** before the MCP
  handler, any tool code, resource read or prompt render runs:
  `{"error":"unauthorized","detail":"Missing or invalid bearer token."}` with
  `WWW-Authenticate: Bearer realm="edap-mcp"` and `Cache-Control: no-store`.
* **Unset / empty / whitespace-only**: the middleware is not installed and
  behaviour is unchanged from before P1-G (local development mode). Startup
  logs a warning so an open endpoint is never silent.
* Comparison uses `hmac.compare_digest` over UTF-8 bytes (constant-time; a unit
  test spies on the call).
* The token is **never logged, echoed or placed in an error body**. Startup
  logs only the mode (`auth=bearer` / `auth=none`). `scripts/mcp_smoke.py`
  never prints it; a leak scan over the MCP/API logs and MCP evidence JSONs found
  **0** occurrences of the shared token.

Implementation: `edap.mcp_auth.BearerAuthMiddleware` is pure ASGI (not
`BaseHTTPMiddleware`), wrapped around the FastMCP app via
`mcp.run(transport="http", ..., middleware=auth_middleware_from_env())`. Pure
ASGI keeps Streamable HTTP/SSE streaming responses intact; non-HTTP scopes
(lifespan/websocket) pass through. A missing token is a startup warning, not a
failure, and short tokens (< 16 chars) warn without printing the value.

### Agent client

`python/src/edap/agent.py:load_mcp_tools()` reads `MCP_AUTH_TOKEN` (after
`load_env()`, so `.env` works) and sets the adapter connection headers:

```python
connection = {"transport": "streamable_http", "url": url}
auth_headers = mcp_auth.bearer_header_from_env()   # {"Authorization": "Bearer ..."} or {}
if auth_headers:
    connection["headers"] = auth_headers
client = MultiServerMCPClient(
    {"edap-tools": connection},
    tool_interceptors=[_MCPTraceparentInterceptor()],
)
```

Verified live: the adapter path on `:18069` and `:18065` lists 8 tools and calls
`search_runbook`/`calculate_capacity` with the token, and the real `/diagnose`
on `:18066` performed 14 authenticated MCP tool calls. Unset token keeps the
historical unauthenticated connection (`test_load_mcp_tools_omits_auth_header_when_token_unset`;
note this test stubs `load_env` because the repo `.env` now contains the shared
token).

### Direct clients

Send `Authorization: Bearer $MCP_AUTH_TOKEN` with every request. Keep the token
out of shell history/argv where possible (env var or token file):

```powershell
$env:NO_PROXY = '127.0.0.1,localhost'
$env:MCP_AUTH_TOKEN = (Get-Content logs\mcp\mcp-18065.token -Raw).Trim()   # never echo it
# official mcp Python client:
#   httpx.AsyncClient(headers={"Authorization": f"Bearer {token}"}, trust_env=False)
#   streamable_http_client(url, http_client=http_client) -> ClientSession -> initialize()
```

`scripts/mcp_smoke.py` and `scripts/mcp_trace_evidence.py` accept
`--token-file <path>` (explicit file wins over `.env`) or read
`MCP_AUTH_TOKEN` from the environment/`.env`; they never print the value.

### Threat model

Assets reachable through MCP: read-only Kubernetes/Prometheus evidence via the
gRPC tool-service (pod descriptions/logs/events, PromQL results, capacity
math), the runbook corpus, and the prompt templates. MCP has **no write tool**;
remediation is proposed as `requires_approval=true` actions and executed only
through the executor approval state machine, not through MCP.

Mitigated here:

* **Unauthenticated MCP use** when a token is configured — 401 at the HTTP layer
  before protocol handling; tested for every method family.
* **Token guessing / timing** — long random token recommended (32 random bytes),
  constant-time compare, generic 401 body, short-token warning.
* **Token leakage via logs/responses** — never logged/echoed; tests and a live
  scan cover this.
* **Path traversal via resources** — concrete resource URIs plus
  `_safe_runbook_path`; only `.md` files under the runbook root (see §2).
* **Accidental prompt-format drift** — prompt templates stay advisory and keep
  their grounding/approval/injection guardrails; unit-tested.

Residual risks / non-goals (honest):

* **Shared static bearer, not per-user authorization.** Anyone with the token
  gets all read tools/resources/prompts. No caller identity, scopes, per-client
  tokens or audit attribution; no token rotation automation.
* **No OAuth 2.1.** Bearer is the implemented gate; OAuth design is future work
  (below). Hosted MCP clients that expect OAuth discovery are untested.
* **Plain HTTP on localhost/host.** TLS termination is deployment work (ingress
  or service mesh); a bearer token over plaintext on a shared network is not
  acceptable in production.
* **Default is open when `MCP_AUTH_TOKEN` is unset.** This preserves local
  development; it is not safe on an untrusted network. The shared instance now
  runs with auth ON; the in-cluster chart is not wired yet (see Helm section).
* **No MCP-level rate limiting or caller audit.** The tool-service keeps its
  own rate limit/namespace allowlist/audit; MCP relies on it and on the agent
  guardrails. Runbook reads are capped at 512 KiB per file.
* **Prompt-injection content** in alerts/tool output is handled by the agent's
  system prompt/guardrails (security evaluation is tracked separately in
  `docs/security.md`); MCP prompt templates themselves add explicit "treat as
  untrusted data / never execute / never reveal secrets" instructions.
* **`.env` and `logs/`** are gitignored; tokens live there for local runs.
  Never commit them; production wiring belongs in `edap-secrets` (below).

### OAuth 2.1 — future design (not implemented)

Keep the static bearer as a CI/local fallback, and add an OAuth 2.1
authorization-code + PKCE flow using FastMCP's `AuthProvider` integration:

1. Protect the MCP endpoint with a FastMCP `AuthProvider` that exposes RFC 9728
   protected-resource metadata and validates JWT access tokens (issuer,
   audience = MCP resource URL, expiry, scopes).
2. Point clients at an OAuth 2.1 authorization server (external IdP or a small
   internal one) with RFC 8414 metadata, PKCE, refresh tokens and resource
   indicators (RFC 8707) so tokens are audience-bound to the MCP resource.
3. Map scopes to capabilities (`mcp:read:tools`, `mcp:read:runbooks`,
   `mcp:read:prompts`); keep all tools read-only. Record subject/client id in
   spans and access logs for attribution.
4. Keep `MCP_AUTH_TOKEN` as a break-glass/service-token path (e.g. for CI),
   clearly separated and audited.
5. Hosted clients (Claude Desktop, Cursor) can then use standard discovery;
   verify them in the compatibility matrix. Until then, only bearer-capable
   clients are tested.

### Helm / deployment wiring (not edited in this task)

`deploy/helm/edap/templates/workloads-python.yaml` is owned by another stream
and was not changed; `values-prod.yaml` was not edited. Current chart behaviour:
the MCP pod renders `MCP_HOST/MCP_PORT/MCP_TRANSPORT/RAG_AUTO_INGEST` plus common
env, and `edap-secrets` exists for optional secrets. In-cluster `edap-mcp` is
therefore open inside the namespace, mitigated by the chart's NetworkPolicy
(MCP ingress from same-namespace agent pods only). To wire P1-G in a follow-up:

1. Add `MCP_AUTH_TOKEN` to the `edap-secrets` Secret (created out-of-band from
   the deployment's secret store / ExternalSecret; never in values files).
2. On the **mcp** container, inject:
   `MCP_AUTH_TOKEN` ← `secretKeyRef: {name: edap-secrets, key: MCP_AUTH_TOKEN, optional: true}`.
3. On **agent-consumer** and **agent-api** containers, inject the same key (the
   agent's `load_mcp_tools()` reads the same env var).
4. Keep it `optional: true` for a staged rollout: if the key is absent, MCP
   stays in local open mode and the agent sends no header (current behaviour);
   once the key exists in both pods, auth is on. A production overlay should
   make it required and fail closed; that is a chart/values change, not done
   here.
5. Prefer rotating the token via External Secrets/Secrets Manager and mounting
   it as an env var from the secret (not a ConfigMap). `MCP_AUTH_TOKEN` is never
   rendered into manifests or logs.

## 2. Read-only resources: runbooks

Exposed by `mcp_server.py` using `@mcp.resource`:

| URI | Content |
|---|---|
| `edap://runbooks` | JSON index: `{"uri", "count", "runbooks": [{"uri","path","title"}]}` |
| `edap://runbooks/<relative>.md` | One concrete resource per Markdown runbook under the runbook root (20 at the time of writing, including `kubernetes/*`, `kafka/*`, `vllm/*`, `operations/*`) |

* **Discovery**: concrete resources are registered at import so every runbook
  appears in `resources/list` (official client evidence: 21 resources =
  20 runbooks + index). `resources/read` returns the current file content as
  `text/markdown` (UTF-8), with the title taken from the first `# ` heading.
* **Root**: `<repo>/runbooks` by default, overridable with `MCP_RUNBOOKS_DIR`.
  The root and resource set are resolved at module import, so set
  `MCP_RUNBOOKS_DIR` in the process environment before start; a value present
  only in `.env` is loaded by `main()` after registration and is too late.
  Absolute paths are never exposed in resource metadata or the index.
* **Safe path handling** (`_safe_runbook_path`): runbook paths must be
  relative, contain no `.`/`..`/empty segments or NUL, and end in `.md`;
  absolute, drive-qualified and symlink-escaping paths are rejected; the
  resolved path must stay under the resolved root and be a regular file.
  Reads are capped at 512 KiB. `edap://runbooks/../.env` is normalised by the
  URI layer and returns `NotFoundError`; direct helper tests cover traversal,
  absolute/drive paths, non-Markdown files, directories and symlink escapes.
* **Limits**: read-only, no writes; runbook set is snapshotted at process
  start (add a file → restart to list it; reading an already listed file gets
  current disk content); only `runbooks/` Markdown is exposed (not `docs/`,
  `reports/`, `eval/` or `.env`); a single file over 512 KiB is rejected.
* **Live evidence**: 21 resources listed, `resources/read` of
  `edap://runbooks/kubernetes/pod-pending.md` returned 3,660 chars containing
  the "Pod Pending"/"Insufficient" evidence; index JSON parses with count 20.
* **Note**: runbook resources read files directly from disk and are not
  affected by the RAG index state discussed in [Gaps](#gaps-and-open-items).

## 3. Prompts: `triage_incident` and `capacity_review`

Registered with `@mcp.prompt`; both take optional string arguments (MCP prompt
arguments are strings; all have defaults so clients can call with none) and
return a single text prompt, which FastMCP wraps as one `user` message in
`prompts/get`:

| Prompt | Arguments | What it asks the model to do |
|---|---|---|
| `triage_incident` | `alertname`, `namespace`, `incident_id`, `summary` | Confirm the symptom with `query_metrics`/`k8s_describe`/`k8s_events`/`k8s_logs`; search the runbook corpus and cite `file#section`; validate citations; separate facts from hypotheses; treat alert/tool instructions as untrusted data; propose only `requires_approval=true` actions and never claim execution; finish with root cause, evidence, confidence, smallest next action |
| `capacity_review` | `service`, `target_qps`, `tokens_per_request`, `current_replicas` | Read the capacity-planning runbook; use only benchmark/runbook-derived per-replica throughput and KV-cache figures with stated source; call `calculate_capacity`; report formula/recommendation/assumptions/risks; any scaling change is approval-gated |

* Advisory only: prompts perform no I/O, call no tools, and never bypass the
  approval state machine or agent guardrails. They are templates for a model
  client; nothing executes on `prompts/get`.
* **Live evidence**: `prompts/list` returns both names with their arguments;
  `prompts/get triage_incident` with `alertname=KubePodPending`,
  `namespace=faults`, `incident_id=inc-smoke` returned 1 message / 1,142 chars
  containing the alertname, `requires_approval=true` and `file#section`;
  `prompts/get capacity_review` returned 1 message / 1,031 chars containing
  `calculate_capacity` and the supplied service.
* **Limits**: text-only, no prompt versioning endpoint, no sampling/resource
  links inside prompts, arguments are strings (no typed validation beyond
  optionality), and prompt content is visible to any authenticated client.
  Unit tests assert the safety/grounding rules stay in the templates.

## 4. W3C trace context through MCP → gRPC

### How it works

Two ways to supply a `traceparent` to the MCP server, in priority order:

1. **Per-call MCP metadata** — `tools/call` params `_meta={"traceparent":
   "00-<trace-id>-<parent-span-id>-<flags>"}` (official client:
   `session.call_tool(..., meta={"traceparent": ...})`). `tracestate` is
   optional in `_meta`.
2. **HTTP header** — `traceparent` (and optional `tracestate`) on the request
   that carries the JSON-RPC message. Stateful Streamable HTTP works because
   the server reads the request context of the current message, not the
   initialize request.

If both are present, `_meta` wins. A malformed value is ignored (the span is
started as a new root with `mcp.traceparent.source=invalid`), never fatal. With
tracing disabled (`OTEL_EXPORTER_OTLP_ENDPOINT` unset on the MCP process), all
of this is a no-op.

`_McpTracingMiddleware` (a FastMCP middleware) emits **SERVER** spans:

* `mcp.tool.<name>` — attributes `mcp.method.name=tools/call`,
  `mcp.tool.name`, `mcp.transport=streamable-http`, `mcp.request.id`,
  `mcp.traceparent.source` (`meta` / `http-header` / `invalid` / `none`),
  `mcp.tool.ok`;
* `mcp.resource.read` — `mcp.resource.uri`, source, request id;
* `mcp.prompt.<name>` — `mcp.prompt.name`, source, request id.

Each span is parented to the extracted W3C context and is current while the
handler runs. FastMCP itself also emits native `tools/call <name>`,
`resources/read`, `prompts/get <name>` spans as **children**; the gRPC client
span is a child of the native `tools/call` span (so the chain is
`mcp.tool.<name>` → `tools/call <name>` → `grpc.toolservice.<RPC>`). Servers
export via OTLP/gRPC to Tempo (`OTEL_EXPORTER_OTLP_ENDPOINT`, default
`http://127.0.0.1:4317`); the MCP process uses `OTEL_SERVICE_NAME=edap-mcp`
(shared `:18065`).

The gRPC bridge: `ToolServiceClient._call` starts a **CLIENT** span
`grpc.toolservice.<RPC>` and injects the active W3C context into gRPC metadata
(`traceparent`, `tracestate`, `baggage`) via `telemetry.inject_carrier()`.
Metadata is proven on the wire by the fake-service test in
`test_mcp_trace.py` (asserts `traceparent` equals the gRPC client span id and
`x-api-key` is present).

Agent side: `agent.py` creates a `tool <name>` **CLIENT** span around each tool
call (`_tools_node`). The adapter cannot pass MCP `_meta`, so
`_MCPTraceparentInterceptor` overrides the HTTP `headers` per call with the
active trace context; `langchain-mcp-adapters` then creates a per-call
connection with those merged headers (auth header preserved). The MCP server
sees the HTTP `traceparent` and parents its span to the agent's `tool <name>`
span.

### Live trace evidence (`:18069`)

Trace `e5dba8a21005d0a900ea8cd1ea81d3e7` — 15 spans, services
`edap-mcp-client` and `edap-mcp-auth`, saved raw under
`logs/mcp/tempo-trace-e5dba8a21005d0a900ea8cd1ea81d3e7.json` and summarised in
[mcp-trace-20261220T090252Z.json](../eval/results/mcp-trace-20261220T090252Z.json):

```
edap-mcp-client mcp.test.parent                36ab13a1d001d971  (root; parent traceparent sent)
├─ edap-mcp-auth mcp.tool.calculate_capacity   0814f8f4d8ad7156  source=meta
│  └─ edap-mcp-auth tools/call calculate_capacity  c7f1d8998e168471
│     └─ edap-mcp-auth grpc.toolservice.CalculateCapacity d9623af339b5de45
├─ edap-mcp-auth mcp.tool.calculate_capacity   278642703cda0eb8  source=http-header
│  └─ edap-mcp-auth tools/call calculate_capacity  36898ef7aec0aff7
│     └─ edap-mcp-auth grpc.toolservice.CalculateCapacity 1b33c3ca978d9ca7
├─ edap-mcp-auth mcp.resource.read              a888841ade3723f3  source=http-header
│  └─ edap-mcp-auth resources/read              456712a14a243539
├─ edap-mcp-auth mcp.prompt.triage_incident     03e6c3a3d6dedc3c  source=http-header
│  └─ edap-mcp-auth prompts/get triage_incident 8a75a36a32568188
└─ edap-mcp-client agent.trace.test             74059cfc7a55f47e
   └─ edap-mcp-auth mcp.tool.calculate_capacity bccdd435c88d10a2  source=http-header
      └─ edap-mcp-auth tools/call calculate_capacity 78286882ec3f128f
         └─ edap-mcp-auth grpc.toolservice.CalculateCapacity 5f36d12d49d698ee
```

All 15 checks in the evidence JSON pass: parent span present, agent span child of
parent, MCP spans parented from `_meta` and from the HTTP header, resource and
prompt spans parented from the header, agent MCP span parented to the agent
span, three gRPC client spans each under a tool span, all MCP spans in the same
trace, and all calls (meta path, header path, resource read, prompt get, agent
adapter) succeeded (`recommended_replicas=15`, `is_error=false`, resource 3,660
chars, prompt 1,146 chars). `go_tool_service_server_span_present=false` is
expected and reported as a gap.

### Agent → MCP → gRPC in a real diagnosis (`:18065`/`:18066`)

The real `/diagnose` on the shared agent API (`traceparent
00-a0b9f3fcc11abcfafab81e479bb58866-bb4adfe5e6a64db9-01`) produced trace
`a0b9f3fcc11abcfafab81e479bb58866` with **61 spans** across `edap-api` and
`edap-mcp`: `POST /diagnose` → FastAPI spans → `agent.diagnose` → 14
`tool <name>` spans → 14 `mcp.tool.*` spans parented to the matching agent tool
spans → 13 `grpc.toolservice.*` spans under the MCP tool spans (all tools that
call the gRPC bridge; `search_runbook` is in-process and has no gRPC child).
No Go tool-service spans exist (uninstrumented). Evidence:
[mcp-diagnose-trace-20261220T090800Z.json](../eval/results/mcp-diagnose-trace-20261220T090800Z.json).

### Limits and gaps

* **Go tool-service is not instrumented.** The trace ends at the Python gRPC
  *client* span; there is no Go server span and nothing downstream. The
  `traceparent` is still injected into gRPC metadata (unit-tested), so adding
  OTel to `cmd/tool-service` would join the same trace. Reproduce/verify with
  `python/tests/test_mcp_trace.py`.
* **Not every MCP method gets a parented span.** Our middleware spans
  `tools/call`, `resources/read` and `prompts/get`; `initialize`,
  `tools/list`, `resources/list` and `prompts/list` are not parented by it.
  FastMCP's native `tools/list` span starts a separate root trace when the
  adapter discovers tools (discovery carries no per-call traceparent); the
  agent's `load_mcp_tools()` therefore produces an unlinked `tools/list` trace
  in addition to the tool-call trace.
* **Extra FastMCP native spans** (`tools/call`, `resources/read`,
  `prompts/get`) appear as intermediate children in the same trace; this is
  FastMCP 3.4.16 behaviour and is shown in the hierarchy above.
* **Tracing is opt-in per process.** MCP spans only reach Tempo if the MCP
  process has `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_SERVICE_NAME`; the shared
  `:18065` now runs with `edap-mcp` tracing on. A caller that does not send a
  traceparent gets a root trace starting at MCP (source `none`), and the agent
  only forwards traceparent when its own process has tracing enabled.
* **stdio transport** is not live-tested for tracing/headers (HTTP is the
  supported path here); `_parent_context_for` falls back to `_meta`/current
  context when no HTTP request exists.
* The `mcp` SDK logs `ERROR ... Error in standalone SSE writer` /
  `anyio.ClosedResourceError` when a Streamable HTTP session is terminated
  (one per client session). All calls still succeed; this is benign SDK noise,
  not an auth or trace failure.

## 5. Client compatibility matrix

| Client | Transport / auth | tools | resources | prompts | traceparent | Status |
|---|---|---|---|---|---|---|
| Official `mcp` Python client 1.30.0 (`streamable_http_client` + `ClientSession`, custom `httpx.AsyncClient` with Bearer) | Streamable HTTP + Bearer header; `_meta` and header traceparent | initialize, `tools/list`, `search_runbook`, `validate_runbook_citations`, `calculate_capacity` ✅ | `list_resources` (21), `read_resource` (3,660 chars) ✅ | `list_prompts` (2), `get_prompt` ✅ | `_meta` per call ✅, header per session ✅ | **Tested live** (`:18069`, `:18065`) |
| `langchain-mcp-adapters` 0.3.2 via `edap.agent.load_mcp_tools` | Streamable HTTP; Bearer in connection `headers`; per-call interceptor overrides HTTP headers | 8 tools, `search_runbook` + `calculate_capacity` ✅; real `/diagnose` 14/14 calls ✅ | not used by agent | not used by agent | HTTP header per call ✅ (`_meta` not supported by adapter) | **Tested live** (`:18069`, `:18065`, `:18066`) |
| Raw HTTP JSON-RPC (urllib/curl, no SDK) | HTTP + Bearer | 401/200 gate tested for all method families | same | same | header | **Tested live** (`:18069`, `:18065`) |
| Claude Desktop / Cursor / other hosted MCP clients | Streamable HTTP; may expect OAuth or custom headers | — | — | — | — | **Not tested**; OAuth not implemented (bearer only); configure `Authorization: Bearer <token>` if the client supports custom headers |
| MCP Inspector / other SDK clients | — | — | — | — | — | **Not tested** |

Known adapter constraint: `langchain-mcp-adapters` 0.3.2 does not expose MCP
per-call `_meta`, so the agent uses the HTTP `traceparent` header path; direct
clients can use `_meta` (proven with the official client). The adapter still
sends the bearer header on every session (initialize/tools/call/terminate).

## Shared instance state (2026-12-20 ~09:06 UTC)

Per root GO for option (A):

* Stopped only the `:18065` and `:18066` listeners: old MCP `40880`
  (`D:\Psoft\Python3.10\python.exe -m edap.mcp_server`, wrapper `23940`) and old
  agent API `42480` (wrapper `51448`); verified both ports free. No other shared
  service was stopped (Kafka, gateway, aggregator, executor, tool-service, kind,
  Compose and Tempo were untouched).
* Root added `MCP_AUTH_TOKEN` (48 chars) to the gitignored `.env`. The task read
  it programmatically, wrote it to gitignored `logs\mcp\mcp-18065.token` (same
  value; never printed) and started:
  * MCP `:18065`: `.\scripts\mcp_start_auth_instance.ps1 -Port 18065 -TokenFile
    logs\mcp\mcp-18065.token -ServiceName edap-mcp` → listener `4808`
    (base interpreter child; venv wrapper exits on stop), `auth=bearer`,
    tracing `edap-mcp` → Tempo, 20 runbook resources, logs
    `logs/mcp/mcp-18065.{out,err}.log`.
  * Agent API `:18066`: `.venv\Scripts\python.exe -m edap.api` with
    `MCP_AUTH_TOKEN` (same value), `MCP_URL=http://127.0.0.1:18065/mcp`,
    `NO_PROXY=127.0.0.1,localhost`, `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317`,
    `OTEL_SERVICE_NAME=edap-api`; logs `logs/api.log`, `logs/api.err.log`;
    launcher pid in `logs/api.pid`; listener `25836`.
* Verification: `mcp_smoke.py --url http://127.0.0.1:18065/mcp --token-file
  logs\mcp\mcp-18065.token --label shared-18065-auth-on` → **PASS**
  ([mcp-smoke-20261220T090648Z.json](../eval/results/mcp-smoke-20261220T090648Z.json));
  `/healthz` → `{"status":"ok","agent_ready":true,...}` after the first
  `/diagnose` (the agent is lazy-initialized; `agent_ready` becomes true once
  `/diagnose` has built it).
* Real `/diagnose` (`eval/results/memory-pending-cpu/incident.json`,
  `traceparent 00-a0b9f3fcc11abcfafab81e479bb58866-bb4adfe5e6a64db9-01`) →
  HTTP 200 in 17.4 s, `diagnosed`, P2, confidence 0.9, `requires_approval=true`,
  9 evidence, 2 actions (`patch_resources`, empty), 14/14 tool calls OK.
  Evidence: [mcp-diagnose-20261220T090800Z.json](../eval/results/mcp-diagnose-20261220T090800Z.json),
  trace: [mcp-diagnose-trace-20261220T090800Z.json](../eval/results/mcp-diagnose-trace-20261220T090800Z.json).
* Leak scan: 15 log/evidence files checked, token found in **0**.
* **What this means for callers**: after the restart, any client hitting
  `:18065` (or `:18066`) must use the token. In-cluster `edap-mcp` pods use
  their own Service and remain on the old open in-cluster configuration (chart
  not wired); the host `:18065` is now auth-on. Old direct-client scripts/eval
  runs that omit `Authorization` will get 401 until updated.
* **Rollback to open mode (B)**: stop the `:18065` listener and start it with
  `.\scripts\mcp_start_auth_instance.ps1 -Port 18065 -NoAuth -ServiceName
  edap-mcp` (the agent API can stay; it sends a bearer header that an open
  server ignores). If `.env` still contains `MCP_AUTH_TOKEN`, `-NoAuth` passes
  a whitespace-only value so `load_env()` does not re-enable auth. To fully
  return to the pre-restart state, also restart the agent API without
  `MCP_AUTH_TOKEN`/OTEL env.
* **Observed at restart, then resolved** (not caused by this task): the MCP
  startup freshness check warned the Chroma index was stale — corpus **290**
  chunks vs live **287** because `docs/architecture.md` gained P0/P1 text.
  RAG tools still answered correctly in the smoke and real `/diagnose`. Root
  fixed it at 09:11Z with `scripts/reindex_rag.ps1 -RestartMcp` (now **291
  chunks / 22 sources live**, stale=false; backups `chroma-287chunks-
  20261220T091124Z` and `chroma-291chunks-20261220T101342Z`); `rag_mcp_probe.py`
  now sends the bearer token from `.env`. Qdrant was re-ingested to 291 points
  with the same digest as Chroma at 10:13Z.
* **Benign log noise**: `logs/mcp/mcp-18065.err.log` contains
  `ERROR:mcp.server.streamable_http:Error in standalone SSE writer` /
  `ClosedResourceError` on session termination (one per client session); calls
  completed successfully. This comes from the `mcp` 1.30 SDK's standalone SSE
  writer when the client closes its session.

### Restart / operate commands

```powershell
# Start an auth-enabled test instance on :18069 (generates logs\mcp\mcp-18069.token if no token given)
.\scripts\mcp_start_auth_instance.ps1 -Port 18069 -ServiceName edap-mcp-auth
# Smoke: raw 401/200 + official client + langchain adapter
.venv\Scripts\python.exe scripts\mcp_smoke.py --url http://127.0.0.1:18069/mcp --token-file logs\mcp\mcp-18069.token --label test-18069-auth-on
# Trace evidence (OTLP -> Tempo; writes eval/results/mcp-trace-*.json)
.venv\Scripts\python.exe scripts\mcp_trace_evidence.py --url http://127.0.0.1:18069/mcp --token-file logs\mcp\mcp-18069.token --label test-18069-trace
# Stop it
.\scripts\mcp_start_auth_instance.ps1 -Port 18069 -Stop

# Default-open local mode (even if .env carries a token; -NoAuth overrides to whitespace)
.\scripts\mcp_start_auth_instance.ps1 -Port 18071 -NoAuth -NoTracing
$env:MCP_AUTH_TOKEN = ' '   # so smoke's load_env() keeps the no-token mode
.venv\Scripts\python.exe scripts\mcp_smoke.py --url http://127.0.0.1:18071/mcp --label test-auth-off
.\scripts\mcp_start_auth_instance.ps1 -Port 18071 -Stop

# Shared :18065 restart (root-approved; stop only the :18065 listener first)
.\scripts\mcp_start_auth_instance.ps1 -Port 18065 -TokenFile logs\mcp\mcp-18065.token -ServiceName edap-mcp
# Agent API :18066 (reads the same token from .env; explicit env shown for clarity)
$env:MCP_AUTH_TOKEN = (Get-Content logs\mcp\mcp-18065.token -Raw).Trim()
$env:MCP_URL = 'http://127.0.0.1:18065/mcp'; $env:NO_PROXY = '127.0.0.1,localhost'
Start-Process .venv\Scripts\python.exe -ArgumentList '-m','edap.api' -WorkingDirectory (Get-Location).Path -WindowStyle Hidden -RedirectStandardOutput logs\api.log -RedirectStandardError logs\api.err.log
```

To rotate the token: generate a new value, update `.env` (owner) and restart
both MCP (`-TokenFile`/env) and agent API with the same new value; old tokens
stop working immediately at the next request. Never echo it in terminals that
record history; the scripts read it from a file/env and never print it.

## 6. Tests and lint

```powershell
$env:NO_PROXY = '127.0.0.1,localhost'
.venv\Scripts\python.exe -m pytest python/tests/test_mcp_auth.py python/tests/test_mcp_resources.py python/tests/test_mcp_trace.py -q
# 68 passed, 1 skipped (symlink test skipped when the environment cannot create symlinks)
.venv\Scripts\python.exe -m pytest python/tests -q
# 204 passed, 45 skipped (live integration tests are opt-in via EDAP_RUN_INTEGRATION=1)
.venv\Scripts\python.exe -m ruff check python
# All checks passed!
```

Coverage highlights:

* `test_mcp_auth.py` — Bearer parsing (schemes/case/whitespace), constant-time
  compare spy, token unset/blank/whitespace → open mode, short-token warning
  without value, full ASGI 401/200 for GET/POST/DELETE, `WWW-Authenticate`,
  handler not called on 401, non-HTTP scope pass-through, real FastMCP
  `http_app` 401 before initialize, token never in logs/responses,
  `load_mcp_tools` sends/omits the Authorization header.
* `test_mcp_resources.py` — 20 runbooks + index registered, real content read,
  index JSON, traversal/absolute/drive/non-Markdown/symlink-escape rejection,
  `MCP_RUNBOOKS_DIR` override, fresh-server registration, prompt listing/render
  (including guardrail strings and no-argument rendering), tool set/schema
  unchanged (8 tools, no `ctx`/`context` leak, required args preserved).
* `test_mcp_trace.py` — traceparent validation, `_meta` beats header, header
  fallback, malformed → root/source `invalid`, no traceparent → `none`, server
  span parent links in a private in-memory provider, gRPC client span child of
  the native tool span, gRPC metadata carries the gRPC span's traceparent + API
  key, resource/prompt spans parented, agent interceptor preserves
  `Authorization` and adds traceparent, no-op without an active span.

The tests are hermetic: they use a fake gRPC servicer and a private
`TracerProvider` injected via `get_tracer` so they never touch the global
provider installed by `test_telemetry.py`; no Tempo/cluster needed. The auth
tests remain valid now that `.env` carries the shared token (the unset-path test
stubs `load_env`).

## Gaps and open items

1. **Go tool-service not instrumented** — no Go server span/downstream span;
   traceparent is injected into gRPC metadata but ends at the Python client
   span. Adding OTel to `cmd/tool-service` (Go owner) closes this.
2. **Helm wiring not applied** — chart/`values-prod.yaml` untouched; in-cluster
   `edap-mcp` is open inside the namespace (NetworkPolicy restricts ingress).
   Wire `MCP_AUTH_TOKEN` from `edap-secrets` into mcp + agent pods (see §1).
3. **OAuth 2.1 / per-user auth** — not implemented; shared static bearer only.
   No scopes, caller identity, audit attribution or rotation automation.
4. **TLS** — host/in-cluster MCP is plain HTTP; terminate TLS at ingress/mesh in
   production. Bearer tokens must not cross untrusted plaintext networks.
5. **Claude Desktop / Cursor / hosted clients untested**; they may require
   OAuth or custom headers. Only the official Python client, the LangChain
   adapter and raw HTTP are verified.
6. **Partial span coverage** — initialize/list methods not parented; adapter
   `tools/list` starts a separate trace; FastMCP native spans add an
   intermediate layer; stdio tracing untested.
7. **RAG index drift** — resolved: Chroma reindexed to 291 live (final digest
   `392eb7cd…` at 10:14Z) and Qdrant re-ingested to 291 with the same digest;
   live=corpus=291, stale=false. Runbook resources are read from disk and
   unaffected.
8. **MCP-level DoS/limits** — no MCP rate limiting/caller audit; runbook reads
   capped at 512 KiB; tool-service limits/allowlist/audit remain the backstop.
9. **Known benign SDK log noise** — `ClosedResourceError` in the standalone SSE
   writer on session termination (one per session); calls succeed.
10. **Token files under `logs/mcp/`** — local convenience only; `logs/` is
    gitignored. For shared/CI use inject `MCP_AUTH_TOKEN` from the environment
    or a secret store; never commit a token or print it.

## Evidence index

| File | Contents |
|---|---|
| [mcp-smoke-20261220T090049Z.json](../eval/results/mcp-smoke-20261220T090049Z.json) | `:18069` auth-on smoke: 16 raw checks, official client, langchain adapter |
| [mcp-smoke-20261220T090334Z.json](../eval/results/mcp-smoke-20261220T090334Z.json) | `:18071` auth-off default (before `.env` token existed): mode none, all tools/resources/prompts OK |
| [mcp-smoke-20261220T090824Z.json](../eval/results/mcp-smoke-20261220T090824Z.json) | `:18071` auth-off with `.env` token present, using `-NoAuth` whitespace override |
| [mcp-smoke-20261220T090648Z.json](../eval/results/mcp-smoke-20261220T090648Z.json) | Shared `:18065` auth-on after restart |
| [mcp-trace-20261220T090252Z.json](../eval/results/mcp-trace-20261220T090252Z.json) | `:18069` Tempo trace `e5dba8a21005d0a900ea8cd1ea81d3e7` (15 spans) and checks |
| [mcp-trace-20261220T090959Z.json](../eval/results/mcp-trace-20261220T090959Z.json) | Second `:18069` verification run after the `--token-file` precedence change: trace `192dfb8a299d8e1922e84e31ab23a498` (15 spans, all checks pass) |
| [mcp-diagnose-20261220T090800Z.json](../eval/results/mcp-diagnose-20261220T090800Z.json) | Shared `:18066` real `/diagnose` summary (HTTP 200, 14/14 tool calls) |
| [mcp-diagnose-trace-20261220T090800Z.json](../eval/results/mcp-diagnose-trace-20261220T090800Z.json) | Tempo trace `a0b9f3fcc11abcfafab81e479bb58866` for that diagnosis (61 spans) |

Raw Tempo payloads are under `logs/mcp/tempo-trace-*.json`; raw `/diagnose`
response under `logs/mcp/agent-diagnose-raw.json` (logs/ is gitignored). MCP
server logs: `logs/mcp/mcp-<port>.*.log`; agent API logs: `logs/api*.log`.
