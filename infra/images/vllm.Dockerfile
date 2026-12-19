# vLLM OpenAI-compatible server image for the EDAP cloud path.
#
# This is a thin, reproducible re-tag of the upstream vLLM OpenAI server image
# so the release workflow can publish it to GHCR with the same immutable SHA
# tag as the Go/Python images. The local kind/Compose stack used a hand-committed
# `edap-vllm:0.31.0` built from a GPU worker image plus `pip install vllm==0.31.0`
# (see docs/vllm-ttft.md); this cloud file deliberately tracks the upstream
# release instead of replaying that manual build.
#
# NOT built or run locally in this task: the image is ~25 GB and serving needs a
# GPU. The release workflow builds it as a best-effort, non-blocking job. No GPU
# node group or vLLM Deployment is shipped by this package; the agent consumes
# an OpenAI-compatible LLM_BASE_URL (external API or a separately deployed
# vLLM). See docs/cloud.md "Gaps".
ARG VLLM_VERSION=v0.31.0
FROM vllm/vllm-openai:${VLLM_VERSION}

LABEL org.opencontainers.image.title="edap-vllm" \
      org.opencontainers.image.description="vLLM OpenAI-compatible server, thin re-tag of upstream vllm/vllm-openai for EDAP" \
      org.opencontainers.image.version="${VLLM_VERSION}"

# No custom layers on purpose: model weights are pulled/mounted at runtime, not
# baked into the image. Entrypoint/CMD/ports come from the upstream image
# (OpenAI API on 8000).
