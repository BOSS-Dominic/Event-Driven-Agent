# Diagnosis agent + FastAPI + Kafka consumer progress — 2026-12-18

This is the Day 3 agent layer. It is implemented and unit-tested; the live LLM
run is waiting for a real model endpoint/API key. The Kafka consumer/actions
path has been smoke-tested against the real Compose Kafka with a scripted agent
(plumbing only).

## Implemented

- `python/src/edap/agent.py`
  - LangGraph `StateGraph`: `agent -> tools -> agent ... -> finalize`.
  - The LLM sees MCP tools loaded with `langchain-mcp-adapters` and chooses
    tool calls; the tool node executes them and appends `ToolMessage` results.
  - A dedicated finalize call produces a Pydantic-validated `Diagnosis`.
  - The graph stops when the model stops calling tools **or** when the step
    budget is reached; the finalizer then uses the evidence collected so far.
- `python/src/edap/schemas.py`
  - `Diagnosis`: status (`diagnosed` / `insufficient_evidence`), root cause,
    confidence, evidence list, proposed actions, `requires_approval`, summary.
  - A `diagnosed` result must include at least one evidence item.
- `python/src/edap/api.py`
  - FastAPI app: `GET /healthz`, `POST /diagnose` with
    `{"incident": <incident JSON>}`.
  - The agent is created lazily; a missing LLM configuration returns 503 with
    the reason rather than crashing the server.
  - Default API port **18066** (override with `AGENT_API_PORT`).
- `python/src/edap/consumer.py`
  - Consumes `incidents` in group `agent` (manual commits, earliest reset),
    diagnoses each incident through the agent, and produces a deterministic
    action message to `actions` (keyed by `incident_id`, `acks=all`, idempotent
    producer).
  - `action_id = uuid5("edap:action:" + incident_id)`, so redelivery and replay
    are deduplicable by the executor. The message contract is
    [schemas/action.json](../schemas/action.json); it carries the full diagnosis,
    approval flag and agent metadata (model, steps, tool calls, tools used).
  - A message is committed only after the action is produced. Agent failures
    re-seek the message and retry after `AGENT_RETRY_DELAY_SECONDS`; unparseable
    "poison" messages are logged and skipped so they cannot loop forever.
- Tests: 15 new tests for agent/API/consumer (all with a deterministic fake
  LLM or scripted agent). The complete Python suite is now 23 tests (20 unit +
  3 live MCP integration tests) and passes; `ruff` is clean.

## Guardrails

| Guardrail | Behaviour |
|---|---|
| Tool allowlist | When `AGENT_GUARDRAILS=true`, only `AGENT_ALLOWED_TOOLS` are bound to the model; if the model still calls another tool, the tool node returns an error `ToolMessage`. Default allowlist: `query_metrics,k8s_describe,k8s_logs,k8s_events,calculate_capacity`. |
| Read-only | The agent has no write tools; MCP-tool-service only exposes read-only RPCs. |
| Step budget | At most `AGENT_MAX_STEPS` (default 6) agent turns; the loop then finalizes with the collected evidence. The budget is enforced even in the `AGENT_GUARDRAILS=false` evaluation arm. |
| Context bound | Each tool result is truncated at 20,000 characters before entering the model context. |
| Approval | With guardrails enabled every proposed action is forced to `requires_approval=true` and the diagnosis itself is marked as requiring approval. |
| Schema validation | The final answer must validate as `Diagnosis`; an unverified "diagnosed" answer without evidence is rejected by Pydantic. |

`AGENT_GUARDRAILS=false` is the future evaluation arm that removes the
allowlist and approval forcing; the step budget remains as an operational hard
limit.

## Environment

| Variable | Default | Meaning |
|---|---|---|
| `LLM_API_KEY` | — (required for live) | OpenAI-compatible API key (DeepSeek/Qwen/OpenAI) |
| `LLM_MODEL` | — (required for live) | Model name, e.g. `deepseek-chat` or `qwen-plus` |
| `LLM_BASE_URL` | OpenAI default | OpenAI-compatible base URL, e.g. `https://api.deepseek.com/v1` |
| `LLM_TEMPERATURE` | `0` | Sampling temperature |
| `LLM_TIMEOUT_SECONDS` | `60` | Per-call timeout |
| `LLM_MAX_RETRIES` | `2` | SDK retries |
| `MCP_URL` | `http://127.0.0.1:18065/mcp` | FastMCP server endpoint |
| `AGENT_GUARDRAILS` | `true` | Enable tool allowlist and approval forcing |
| `AGENT_MAX_STEPS` | `6` | Agent turn budget |
| `AGENT_ALLOWED_TOOLS` | five tools above | Comma-separated allowlist |
| `AGENT_API_HOST` / `AGENT_API_PORT` | `0.0.0.0` / `18066` | FastAPI bind |
| `KAFKA_BOOTSTRAP` | `localhost:29092` | Kafka brokers for the consumer |
| `INCIDENTS_TOPIC` / `ACTIONS_TOPIC` | `incidents` / `actions` | Consumer input / producer output |
| `AGENT_GROUP_ID` | `agent` | Consumer group |
| `AGENT_RETRY_DELAY_SECONDS` | `2` | Re-seek retry delay after an agent failure |
| `AGENT_AUTO_OFFSET_RESET` | `earliest` | New consumer-group start position |

The MCP server and Go tool-service still need `NO_PROXY=127.0.0.1,localhost`
when the Windows system proxy would otherwise intercept localhost traffic.
Python entry points load a repo-root `.env` if present (copy `.env.example`),
so the LLM variables can live there instead of the shell; process environment
variables take precedence.

## Run (once an LLM endpoint is available)

```bash
# prerequisites: tool-service :50051, FastMCP :18065, Prometheus port-forward :19090
export LLM_BASE_URL=https://api.deepseek.com/v1
export LLM_API_KEY=...
export LLM_MODEL=deepseek-chat
export NO_PROXY=127.0.0.1,localhost

python -m edap.api            # or: edap-api
curl -sS http://127.0.0.1:18066/healthz
# request body: {"incident": <contents of scripts/examples/incident-pod-pending.json>}
curl -sS -X POST http://127.0.0.1:18066/diagnose \
  -H 'Content-Type: application/json' --data-binary @request.json
```

`scripts/examples/incident-pod-pending.json` is a real incident produced by the
kind fault chain in the 2026-12-18 session.

To consume incidents continuously (after the Compose stack, tool-service,
FastMCP and LLM env are ready):

```bash
export KAFKA_BOOTSTRAP=localhost:29092
export AGENT_GROUP_ID=agent
python -m edap.consumer     # or: edap-consumer
```

### Kafka mechanical smoke (fake agent, real Kafka)

On 2026-12-18 the consumer was exercised against the real Compose Kafka with a
scripted `FakeAgent` and two temporary topics (since deleted):

1. the real incident `02fd8bcd-...` was produced to `incidents_smoke`;
2. `IncidentConsumer` (new group, manual commit) consumed it and produced one
   action to `actions_smoke`;
3. the action was read back and verified: correct `incident_id`, deterministic
   `action_id`, `status=proposed`, `requires_approval=true`, full diagnosis and
   agent metadata.

This verifies the Kafka plumbing, not the model: the final demo/evaluation will
use the real LLM path once credentials are available.

## Not yet live-tested

- **Real LLM run:** this environment has no `LLM_API_KEY` / `LLM_MODEL` set, so
  the agent tests use a fake chat model (the same one can return scripted tool
  calls and a structured `Diagnosis`). Per the project's no-mock rule, no demo
  or evaluation number will be claimed until a real model endpoint is used.
  Running `python -m edap.consumer` or `python -m edap.api` against real
  incidents still requires an OpenAI-compatible endpoint and key.
- **Executor:** consuming `actions`, approval state machine, idempotent
  execution and audit are the next Day 4 item; the action schema above is the
  contract.
- **RAG search tool** (Chroma) in the FastMCP server (Day 4).
- **5 real scenarios + 16-scenario evaluation harness** (Day 4/7).
