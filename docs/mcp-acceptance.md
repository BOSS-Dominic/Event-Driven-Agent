# MCP -> gRPC tool chain acceptance — 2026-12-18

Goal: make the Day 3 tool path real end-to-end and prove it with the live kind
cluster from [kind-acceptance.md](kind-acceptance.md).

```
LangGraph agent (next) -> FastMCP server (Python) -> gRPC -> Go tool-service
                       -> Prometheus / Kubernetes API (read-only)
```

## Components verified

- **Go tool-service** (`cmd/tool-service`, `internal/toolservice`): Prometheus
  instant queries, read-only Kubernetes describe/logs/events for pod/node/pvc/
  deployment/service, deterministic capacity calculator. Auth (`x-api-key` /
  bearer), namespace allowlist, rate limit, request timeout and one JSON audit
  line per call are in the unary interceptor.
- **Python gRPC client** (`python/src/edap/toolclient.py`): typed wrapper over
  the generated `edap.tools.v1` stubs; maps `grpc.RpcError` to
  `ToolServiceError`.
- **FastMCP server** (`python/src/edap/mcp_server.py`): exposes
  `query_metrics`, `k8s_describe`, `k8s_logs`, `k8s_events`,
  `calculate_capacity`. RAG search is intentionally not exposed yet (Day 4).

## Evidence

### Unit tests

- `go test ./...` — tool-service package covers Prometheus vector decoding,
  capacity math, pod/PVC/node describe, event filtering, missing object,
  namespace denial, auth and rate-limit interceptors.
- `pytest python/tests -q` — 8 passed: 5 unit tests use an in-process fake gRPC
  server; 3 live integration tests are enabled with `EDAP_RUN_INTEGRATION=1`.

### Direct gRPC smoke test against the live cluster

| Call | Result |
|---|---|
| `QueryPrometheus(sum by (phase) (kube_pod_status_phase{namespace="faults"}))` | `Pending=4` (the four real fault pods) |
| `DescribeKubernetes(pod, faults, pending-cpu-...)` | `phase=Pending`, `PodScheduled=False reason=Unschedulable`, message contains `Insufficient cpu`; real `FailedScheduling` events |
| `GetPodLogs(monitoring, kube-state-metrics, tail_lines=5)` | 5 real log lines |
| `CalculateCapacity(100 qps x 1000 tokens / 5000 tps, +20%)` | 24 replicas |
| call without API key | `UNAUTHENTICATED` |
| describe in namespace `default` (not allowlisted in this run) | `PERMISSION_DENIED` |

The tool-service audit log records method, code, duration, remote address and
the resource arguments:

```json
{"level":"INFO","msg":"tool call","service":"tool-service","audit":true,"method":"/edap.tools.v1.ToolService/QueryPrometheus","code":"OK","duration_ms":10,"remote":"127.0.0.1:12766","query":"sum by (phase) (kube_pod_status_phase{namespace=\"faults\"})"}
```

### MCP path (LangChain MCP adapter -> FastMCP -> gRPC)

`MultiServerMCPClient` connected to `http://127.0.0.1:18065/mcp`, listed all
five tools and invoked:

- `query_metrics` -> real `Pending=4` vector from the kind Prometheus;
- `k8s_describe` -> `Insufficient cpu` evidence for the pending pod;
- `calculate_capacity(50 qps, 1000 tokens, 4000 tps, +20%)` -> 15 replicas.

`python/tests/test_mcp_integration.py` asserts the tool list, the live metrics
query and the deterministic capacity result.

## How to run locally

```bash
# 1. Prometheus from kind on a host port (19090 avoids clashing with the
#    other local Prometheus on 9090)
kubectl -n monitoring port-forward svc/monitoring-kube-prometheus-prometheus 19090:9090

# 2. Go gRPC tool-service (host)
KUBECONFIG=... K8S_CONTEXT=kind-aiops PROMETHEUS_URL=http://127.0.0.1:19090 \
ALLOWED_NAMESPACES=faults,monitoring TOOL_API_KEY=local-dev-key \
go run ./cmd/tool-service

# 3. Python FastMCP server (monitoring was added to the allowlist above only to
#    test k8s_logs against a running pod; the safe default is "faults")
TOOL_SERVICE_ADDR=127.0.0.1:50051 TOOL_API_KEY=local-dev-key \
MCP_HOST=127.0.0.1 MCP_PORT=18065 \
NO_PROXY=127.0.0.1,localhost \
.venv/Scripts/python -m edap.mcp_server

# 4. Tests (from the python/ directory)
EDAP_RUN_INTEGRATION=1 NO_PROXY=127.0.0.1,localhost \
..\.venv\Scripts\python -m pytest tests -q
```

Environment notes from this machine:

- **HTTP proxy:** the Windows system proxy (Privoxy) made `httpx` route
  `http://127.0.0.1:...` through the proxy (`500 Internal Privoxy Error`).
  `NO_PROXY=127.0.0.1,localhost` fixes it. Normal developer machines with no
  system proxy do not need this.
- **MCP port:** 8765 was already occupied, so the local default in this repo is
  **18065**.
- **FastMCP / mcp versions:** FastMCP 4.x requires `mcp` 2.x while
  `langchain-mcp-adapters` 0.3.2 pins `mcp<2`. The working set is FastMCP
  3.4.16 + mcp 1.30.0 + langchain-mcp-adapters 0.3.2 (pinned in
  `python/pyproject.toml` and `python/requirements.txt`).
- **Go build under memory pressure:** on this 32 GB machine with Docker Desktop
  (15.5 GB WSL) and many running containers, linking the Kubernetes client
  initially failed with Windows `VirtualAlloc ... errno=1455`. Building with
  `GOMEMLIMIT=900MiB go build -p 2 -ldflags="-s -w"` succeeded; this is an
  environment workaround, not a code requirement.

## Not yet done

- LangGraph agent consuming `incidents`, choosing tools through the MCP client
  and producing validated action proposals (needs a real LLM endpoint/API key).
- RAG search tool (Chroma, Day 4) added to the FastMCP server.
- Guardrail enforcement in the agent (read-only default, step budget, approval
  for dangerous actions) and the FastAPI HTTP surface.
- vLLM metrics scenario, executor, 192-run evaluation.
