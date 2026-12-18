"""Live retrieval checks over the real runbook corpus.

Skipped unless EDAP_RUN_RAG_INTEGRATION=1. The first run downloads the ONNX
all-MiniLM-L6-v2 model (~83 MB) used by Chroma's default embedding function.
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from edap.rag.ingest import build_index
from edap.rag.paths import find_repo_root
from edap.rag.service import RunbookRAG

pytestmark = pytest.mark.skipif(
    os.getenv("EDAP_RUN_RAG_INTEGRATION") != "1",
    reason="set EDAP_RUN_RAG_INTEGRATION=1 to run real embedding/retrieval tests",
)

CASES = [
    ("Pod Pending Insufficient cpu FailedScheduling", "runbooks/kubernetes/pod-pending.md"),
    ("nodeSelector mismatch node affinity Pending", "runbooks/kubernetes/pod-pending.md"),
    ("CrashLoopBackOff Back-off restarting failed container bad command", "runbooks/kubernetes/crashloopbackoff.md"),
    ("CrashLoopBackOff dependency unavailable connection refused", "runbooks/kubernetes/crashloopbackoff.md"),
    ("OOMKilled exit code 137 memory limit too low", "runbooks/kubernetes/oomkilled.md"),
    ("ImagePullBackOff manifest unknown bad tag", "runbooks/kubernetes/imagepullbackoff.md"),
    ("ImagePullBackOff registry unreachable authentication failure", "runbooks/kubernetes/imagepullbackoff.md"),
    ("PVC Pending ProvisioningFailed storageclass not found", "runbooks/kubernetes/pvc-pending.md"),
    ("PVC Pending accessModes ReadWriteMany no persistent volumes available", "runbooks/kubernetes/pvc-pending.md"),
    ("consumer lag slow consumer aggregator edap_consumer_lag", "runbooks/kafka/consumer-lag.md"),
    ("consumer down aggregator stopped lag keeps growing", "runbooks/kafka/consumer-lag.md"),
    ("TTFT KV cache gpu_cache_usage_perc preemption vllm", "runbooks/vllm/ttft-degradation.md"),
    ("TTFT concurrency queueing num_requests_waiting", "runbooks/vllm/ttft-degradation.md"),
    ("HTTP 5xx backend timeout upstream latency 504", "runbooks/kubernetes/http-5xx.md"),
    ("HTTP 5xx gateway retry storm upstream retries", "runbooks/kubernetes/http-5xx.md"),
    ("capacity planning replicas headroom tokens per second", "runbooks/operations/capacity-planning.md"),
    ("vLLM benchmark concurrency QPS TTFT 46 QPS", "reports/vllm/rtx5070ti-qwen1.5b-2026-10-29.md"),
]


@pytest.fixture(scope="module")
def rag(tmp_path_factory):
    persist = tmp_path_factory.mktemp("chroma-rag")
    manifest = build_index(
        root=find_repo_root(),
        persist_path=persist,
        collection="edap_runbooks_test",
        force=True,
    )
    assert manifest["status"] == "built"
    assert manifest["chunk_count"] > 50
    return RunbookRAG(
        repo_root=str(find_repo_root()),
        persist=str(persist),
        collection="edap_runbooks_test",
        auto_ingest=False,
    )


@pytest.mark.parametrize("query,expected_source", CASES)
def test_expected_runbook_is_retrieved_in_top_5(rag, query, expected_source):
    results = rag.search(query, top_k=5)
    sources = [result.source for result in results]
    assert expected_source in sources, f"{query!r} -> {sources}"


def test_category_filter(rag):
    results = rag.search("vllm kv cache", top_k=3, category="vllm")
    assert results
    assert all(result.category == "vllm" for result in results)
    assert all(result.citation.startswith("runbooks/vllm/") for result in results)


def test_citation_shape(rag):
    results = rag.search("Pod Pending Insufficient cpu", top_k=3)
    assert results
    assert results[0].citation == f"{results[0].source}#{results[0].section}"
    assert 0.0 <= results[0].score <= 1.0


def test_manifest_and_chunks_are_persisted(rag):
    persist = Path(rag.persist)
    assert (persist / "manifest.json").is_file()
    assert (persist / "chunks.jsonl").is_file()
    assert rag.count() > 50
