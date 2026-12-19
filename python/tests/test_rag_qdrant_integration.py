"""Live retrieval checks over the real corpus with the Qdrant backend.

Skipped unless ``EDAP_RUN_QDRANT_INTEGRATION=1``. Requires a running Qdrant
(``docker compose -f deploy/compose.yml up -d qdrant``; default
``RAG_QDRANT_URL=http://127.0.0.1:6333``) and reuses the same ONNX embedding
model/corpus/queries as the Chroma integration test.
"""
from __future__ import annotations

import os
from pathlib import Path

import pytest
from test_rag_search_integration import CASES

from edap.rag.ingest import build_index
from edap.rag.paths import find_repo_root
from edap.rag.service import RunbookRAG
from edap.rag.store import create_store

pytestmark = pytest.mark.skipif(
    os.getenv("EDAP_RUN_QDRANT_INTEGRATION") != "1",
    reason="set EDAP_RUN_QDRANT_INTEGRATION=1 (and start Qdrant) to run live Qdrant tests",
)

COLLECTION = "edap_runbooks_qdrant_test"


@pytest.fixture(scope="module")
def rag(tmp_path_factory):
    persist = tmp_path_factory.mktemp("qdrant-rag-artifacts")
    manifest = build_index(
        root=find_repo_root(),
        persist_path=persist,
        collection=COLLECTION,
        force=True,
        backend="qdrant",
    )
    assert manifest["status"] == "built"
    assert manifest["backend"] == "qdrant"
    assert manifest["chunk_count"] > 50
    store = RunbookRAG(
        repo_root=str(find_repo_root()),
        persist=str(persist),
        collection=COLLECTION,
        auto_ingest=False,
        backend="qdrant",
    )
    yield store
    # Leave no test collection behind in the shared Qdrant instance.
    create_store(backend="qdrant", persist_dir=persist, collection=COLLECTION).reset()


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
    assert -1.0 <= results[0].score <= 1.0


def test_manifest_and_artifacts_record_qdrant(rag):
    persist = Path(rag.persist)
    assert (persist / "manifest.json").is_file()
    assert (persist / "chunks.jsonl").is_file()
    import json

    manifest = json.loads((persist / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["backend"] == "qdrant"
    assert manifest["store"]["collection"] == COLLECTION
    assert rag.count() > 50
