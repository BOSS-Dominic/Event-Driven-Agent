# Python image for the EDAP MCP server, agent consumer and FastAPI.
#
# One image, three entry points (console scripts installed from pyproject.toml):
#   edap-mcp       FastMCP server            (default CMD; port 18065)
#   edap-consumer  incidents -> agent -> actions
#   edap-api       FastAPI /healthz,/diagnose (port 18066)
#
# Build with the python/ directory as the context, because the root
# .dockerignore excludes python/ for the Go images:
#
#   docker build -f deploy/python.Dockerfile -t edap-python:tier3 python
#
# If PyPI is slow, override the index:
#   docker build -f deploy/python.Dockerfile -t edap-python:tier3 python \
#     --build-arg PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
#
# The image deliberately does NOT contain the runbook RAG index or the ONNX
# embedding model. RAG_AUTO_INGEST defaults to true in the app; the chart sets
# it to false for kind so the MCP server starts without downloading a model,
# and search_runbook returns an empty result set until an index is mounted or
# ingested (see docs/tier3.md "Gaps").
FROM python:3.10-slim

ARG PIP_INDEX_URL=https://pypi.org/simple
ENV PIP_INDEX_URL=${PIP_INDEX_URL} \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOME=/tmp

WORKDIR /app

# Non-root runtime user (matches the Go images' uid 65534 convention: any
# non-root uid is fine; 10001 leaves 65534 free).
RUN groupadd --system --gid 10001 edap \
    && useradd --system --uid 10001 --gid edap --home-dir /tmp --shell /usr/sbin/nologin edap

# Dependencies first so source edits do not invalidate the wheel layer.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml ./
COPY src ./src
# --no-deps: requirements.txt is the pinned, tested dependency set (including
# onnxruntime/chromadb, which are transitive in pyproject but pinned there).
RUN pip install --no-cache-dir --no-deps .

USER 10001:10001

EXPOSE 18065 18066
CMD ["edap-mcp"]
