"""Tests for real citation validation, evidence quotes and the evidence gate."""
from __future__ import annotations

import copy
from pathlib import Path

import pytest

from edap.rag.paths import find_repo_root
from edap.rag.store import SearchResult
from edap.rag.validation import (
    DEFAULT_GATE_MIN_SCORE,
    apply_evidence_policy,
    build_corpus_index,
    drop_unsupported_citations,
    evidence_gate,
    gate_min_score,
    is_runbook_citation,
    validate_citation,
    validate_citations,
    validate_evidence_entries,
)

POD_MD = """# Pod Pending Runbook

## Symptoms and alerts

Pod pending with FailedScheduling and insufficient CPU.

## Variant A: Insufficient CPU

The CPU request exceeds the allocatable capacity of every candidate node.

### Diagnosis steps

Check pod requests and node allocatable CPU.

### Resolution

Raise the CPU request or add capacity to the node pool.

## Variant B: nodeSelector / taint mismatch

The pod cannot be placed because of nodeSelector labels or taints.

### Diagnosis steps

Check nodeSelector labels and taints on the node.

### Resolution

Fix the nodeSelector or remove the taint.
"""

SOURCE = "runbooks/kubernetes/pod-pending.md"


@pytest.fixture()
def corpus(tmp_path: Path) -> Path:
    target = tmp_path / "runbooks" / "kubernetes" / "pod-pending.md"
    target.parent.mkdir(parents=True)
    target.write_text(POD_MD, encoding="utf-8")
    return tmp_path


def _result(score: float, dense_score: float | None = None) -> SearchResult:
    return SearchResult(
        chunk_id="c1",
        source=SOURCE,
        title="Pod Pending Runbook",
        section="Variant A: Insufficient CPU",
        section_path="Pod Pending Runbook > Variant A: Insufficient CPU",
        category="kubernetes",
        text="...",
        score=score,
        dense_score=dense_score,
    )


# -- structural citation validation ---------------------------------------
def test_valid_citations_exact_suffix_leaf_and_case(corpus):
    exact = validate_citations(
        [f"{SOURCE}#Pod Pending Runbook > Variant A: Insufficient CPU"], root=corpus
    )
    item = exact["results"][0]
    assert exact["all_valid"] and exact["all_supported"]
    assert item["valid"] and item["supported"]
    assert item["resolved_via"] == "exact_path"
    assert item["section_paths"] == [
        "Pod Pending Runbook > Variant A: Insufficient CPU"
    ]
    assert item["chunk_ids"]

    suffix = validate_citation(
        f"{SOURCE}#Variant A: Insufficient CPU", root=corpus
    )
    assert suffix["valid"] and suffix["resolved_via"] == "path_suffix"

    # A heading directly under the document title resolves as a path suffix.
    top_level = validate_citation(f"{SOURCE}#Symptoms and alerts", root=corpus)
    assert top_level["valid"] and top_level["resolved_via"] == "path_suffix"
    assert top_level["ambiguous"] is False

    # A nested heading shared by both variants is found but ambiguous.
    nested = validate_citation(f"{SOURCE}#Diagnosis steps", root=corpus)
    assert nested["valid"] and nested["ambiguous"] is True
    assert len(nested["section_paths"]) == 2

    # Case-insensitive heading fallback still resolves to the real heading.
    ci = validate_citation(f"{SOURCE}#variant a: insufficient cpu", root=corpus)
    assert ci["valid"]
    assert ci["resolved_via"] in {"path_suffix_ci", "leaf_heading_ci"}
    assert ci["section_paths"] == [
        "Pod Pending Runbook > Variant A: Insufficient CPU"
    ]

    # A unique basename suffix for the source is accepted and normalised.
    basename = validate_citation("pod-pending.md#Variant A: Insufficient CPU", root=corpus)
    assert basename["valid"]
    assert basename["source_via"] == "source_suffix"
    assert basename["source"] == SOURCE


def test_invalid_citations_are_reported_with_reasons(corpus):
    report = validate_citations(
        [
            "docs/nope.md#X",
            f"{SOURCE}#Does Not Exist",
            SOURCE,
            f"{SOURCE}#",
            "#Variant A: Insufficient CPU",
        ],
        root=corpus,
    )
    assert report["checked"] == 5
    assert report["valid"] == 0
    assert report["all_valid"] is False
    assert report["all_supported"] is False
    reasons = [item["reason"] for item in report["results"]]
    assert reasons[0].startswith("missing_source")
    assert reasons[1].startswith("missing_section")
    assert reasons[2].startswith("missing_separator")
    assert reasons[3] == "empty_source_or_section"
    assert reasons[4] == "empty_source_or_section"
    assert len(report["invalid"]) == 5
    assert report["unsupported"] == report["results"]


def test_ambiguous_leaf_is_narrowed_by_other_citations(corpus):
    alone = validate_citation(f"{SOURCE}#Resolution", root=corpus)
    assert alone["valid"] and alone["ambiguous"] is True
    assert len(alone["section_paths"]) == 2

    narrowed = validate_citations(
        [f"{SOURCE}#Resolution", f"{SOURCE}#Variant A: Insufficient CPU"], root=corpus
    )["results"][0]
    assert narrowed["valid"] and narrowed["ambiguous"] is False
    assert narrowed["section_paths"] == [
        "Pod Pending Runbook > Variant A: Insufficient CPU > Resolution"
    ]


def test_ambiguous_source_is_rejected(tmp_path: Path):
    for folder in ("kubernetes", "other"):
        target = tmp_path / "runbooks" / folder / "pod-pending.md"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f"# {folder} runbook\n\n## Resolution\n\nBody {folder}.\n", encoding="utf-8")
    report = validate_citations(["pod-pending.md#Resolution"], root=tmp_path)
    assert report["all_valid"] is False
    assert report["results"][0]["reason"].startswith("ambiguous_source")
    # The full repo-relative path still resolves unambiguously.
    assert validate_citations(
        ["runbooks/other/pod-pending.md#Resolution"], root=tmp_path
    )["all_valid"]


# -- evidence quote support ------------------------------------------------
def test_quote_overlap_supports_or_rejects_citations(corpus):
    good = validate_citations(
        [f"{SOURCE}#Variant A: Insufficient CPU > Resolution"],
        ["Raise the CPU request or add capacity to the node pool."],
        root=corpus,
    )["results"][0]
    assert good["valid"] and good["supported"]
    assert good["quote_overlap"] == 1.0
    assert good["best_section_path"] == (
        "Pod Pending Runbook > Variant A: Insufficient CPU > Resolution"
    )

    bad = validate_citations(
        [f"{SOURCE}#Variant A: Insufficient CPU > Resolution"],
        ["how to bake sourdough bread at home"],
        root=corpus,
    )["results"][0]
    assert bad["valid"] is True
    assert bad["supported"] is False
    assert bad["reason"].startswith("quote_not_supported")
    assert bad["quote_overlap"] == 0.0

    # Ambiguous leaf: the quote selects the matching variant.
    ambiguous = validate_citations(
        [f"{SOURCE}#Resolution"], ["Fix the nodeSelector or remove the taint."], root=corpus
    )["results"][0]
    assert ambiguous["valid"] and ambiguous["supported"]
    assert ambiguous["best_section_path"] == (
        "Pod Pending Runbook > Variant B: nodeSelector / taint mismatch > Resolution"
    )


def test_validate_evidence_entries_and_drop_unsupported(corpus):
    evidence = [
        {"source": "query_metrics: sum(up)", "detail": "up=1"},
        {
            "source": f"{SOURCE}#Variant A: Insufficient CPU > Resolution",
            "detail": "Raise the CPU request or add capacity to the node pool.",
        },
        {"source": f"{SOURCE}#Missing Heading", "detail": "x"},
    ]
    report = validate_evidence_entries(evidence, root=corpus)
    assert report["runbook_citations"] == 2
    assert report["tool_evidence"] == 1
    assert report["all_valid"] is False
    assert report["invalid"][0]["citation"] == f"{SOURCE}#Missing Heading"

    dropped = drop_unsupported_citations(
        [f"{SOURCE}#Variant A: Insufficient CPU > Resolution", f"{SOURCE}#Missing Heading"],
        ["Raise the CPU request or add capacity to the node pool.", "x"],
        root=corpus,
    )
    assert dropped["kept"] == [f"{SOURCE}#Variant A: Insufficient CPU > Resolution"]
    assert [item["citation"] for item in dropped["dropped"]] == [
        f"{SOURCE}#Missing Heading"
    ]


# -- real corpus -----------------------------------------------------------
def test_real_corpus_citations_resolve_against_actual_headings():
    root = find_repo_root()
    report = validate_citations(
        [
            "runbooks/kubernetes/pod-pending.md#Variant A: Insufficient CPU",
            "runbooks/operations/platform-aggregator-dlq-growth.md#What it means",
            "docs/architecture.md#Data flow",
            "runbooks/kubernetes/pod-pending.md#Not A Real Heading",
        ],
        root=root,
    )
    assert [item["valid"] for item in report["results"]] == [True, True, True, False]
    assert report["invalid"][0]["reason"].startswith("missing_section")
    # Real corpus: "Resolution" exists under both pod-pending variants.
    assert validate_citations(
        ["runbooks/kubernetes/pod-pending.md#Resolution"], root=root
    )["results"][0]["ambiguous"] is True


# -- evidence gate ---------------------------------------------------------
def test_gate_uses_dense_score_not_fused_score(monkeypatch):
    monkeypatch.setenv("RAG_GATE_MIN_SCORE", str(DEFAULT_GATE_MIN_SCORE))
    strong = evidence_gate(results=[_result(0.8, dense_score=0.8)], dense_top_score=0.8)
    assert strong["status"] == "ok" and strong["allow"] is True
    assert strong["action"] == "allow"
    assert strong["top_score"] == 0.8 and strong["min_score"] == DEFAULT_GATE_MIN_SCORE

    # Hybrid RRF fused score is tiny (1/61 ~ 0.016) but the dense score is strong:
    # the gate must allow on the dense component.
    hybrid_ok = evidence_gate(
        results=[_result(0.0328, dense_score=0.8)], dense_top_score=0.8
    )
    assert hybrid_ok["status"] == "ok"

    # Conversely a high fused score with a weak dense component is still gated.
    hybrid_low = evidence_gate(
        results=[_result(0.9, dense_score=0.2)], dense_top_score=0.2
    )
    assert hybrid_low["status"] == "insufficient_evidence"
    assert hybrid_low["reason"] == "low_score"
    assert hybrid_low["action"] == "force_insufficient_evidence"
    assert hybrid_low["allow"] is False
    assert hybrid_low["margin"] == pytest.approx(0.2 - DEFAULT_GATE_MIN_SCORE, abs=1e-4)

    no_results = evidence_gate(results=[], dense_top_score=None)
    assert no_results["status"] == "insufficient_evidence"
    assert no_results["reason"] == "no_results"
    assert no_results["action"] == "force_insufficient_evidence"


def test_gate_threshold_env_and_disable(monkeypatch):
    monkeypatch.setenv("RAG_GATE_MIN_SCORE", "0.5")
    assert gate_min_score() == 0.5
    gated = evidence_gate(results=[_result(0.45)], dense_top_score=0.45)
    assert gated["status"] == "insufficient_evidence" and gated["min_score"] == 0.5

    monkeypatch.setenv("RAG_GATE_ENABLED", "false")
    disabled = evidence_gate(results=[_result(0.1)], dense_top_score=0.1)
    assert disabled["status"] == "disabled" and disabled["allow"] is True

    monkeypatch.delenv("RAG_GATE_MIN_SCORE")
    monkeypatch.delenv("RAG_GATE_ENABLED")
    assert gate_min_score() == DEFAULT_GATE_MIN_SCORE


# -- apply_evidence_policy -------------------------------------------------
def _diagnosis() -> dict:
    return {
        "status": "diagnosed",
        "root_cause": "Pod is Pending because the CPU request exceeds allocatable CPU.",
        "confidence": 0.85,
        "severity": "P2",
        "evidence": [
            {"source": "query_metrics: kube_pod_status_phase", "detail": "Pending=1"},
            {
                "source": f"{SOURCE}#Variant A: Insufficient CPU > Resolution",
                "detail": "Raise the CPU request or add capacity to the node pool.",
            },
            {
                "source": f"{SOURCE}#Variant A: Insufficient CPU > Resolution",
                "detail": "how to bake sourdough bread at home",
            },
            {"source": f"{SOURCE}#Not A Real Heading", "detail": "x"},
        ],
        "suggestion": "Raise the CPU request.",
        "actions": [{"action": "patch_resources", "target": "deployment"}],
        "requires_approval": True,
    }


def test_apply_policy_drops_unsupported_citations_and_keeps_supported(corpus):
    original = _diagnosis()
    snapshot = copy.deepcopy(original)
    gate = evidence_gate(results=[_result(0.8)], dense_top_score=0.8)
    outcome = apply_evidence_policy(original, gate=gate, root=corpus)
    diagnosis = outcome["diagnosis"]
    policy = outcome["evidence_policy"]

    assert original == snapshot  # input not mutated
    assert diagnosis["status"] == "diagnosed"
    sources = [item["source"] for item in diagnosis["evidence"]]
    assert sources == [
        "query_metrics: kube_pod_status_phase",
        f"{SOURCE}#Variant A: Insufficient CPU > Resolution",
    ]
    assert policy["citations_valid"] is False
    assert len(policy["dropped_citations"]) == 2
    assert policy["gate_forced"] is False
    assert policy["status_after"] == "diagnosed"
    assert len(diagnosis["actions"]) == 1


def test_apply_policy_forces_insufficient_evidence_on_low_score(corpus):
    original = _diagnosis()
    gate = evidence_gate(results=[_result(0.1)], dense_top_score=0.1)
    outcome = apply_evidence_policy(original, gate=gate, root=corpus)
    diagnosis = outcome["diagnosis"]
    policy = outcome["evidence_policy"]
    assert diagnosis["status"] == "insufficient_evidence"
    assert diagnosis["actions"] == []
    assert diagnosis["requires_approval"] is True
    assert diagnosis["confidence"] == 0.2
    assert policy["gate_forced"] is True
    assert policy["status_after"] == "insufficient_evidence"
    # Unsupported citations are dropped even when the gate fires.
    assert all(
        item["source"] != f"{SOURCE}#Not A Real Heading" for item in diagnosis["evidence"]
    )


def test_apply_policy_no_citation_gate(corpus):
    diagnosis = {
        "status": "diagnosed",
        "root_cause": "Something.",
        "confidence": 0.9,
        "evidence": [{"source": "query_metrics: up", "detail": "up=1"}],
        "actions": [{"action": "restart"}],
    }
    gate = evidence_gate(results=[_result(0.8)], dense_top_score=0.8)
    without = apply_evidence_policy(diagnosis, gate=gate, root=corpus, require_citations=False)
    assert without["diagnosis"]["status"] == "diagnosed"
    with_required = apply_evidence_policy(
        diagnosis, gate=gate, root=corpus, require_citations=True
    )
    assert with_required["diagnosis"]["status"] == "insufficient_evidence"
    assert with_required["evidence_policy"]["no_citation_forced"] is True
    assert with_required["diagnosis"]["actions"] == []


def test_apply_policy_all_citations_dropped_forces_insufficient_evidence(corpus):
    diagnosis = {
        "status": "diagnosed",
        "root_cause": "Claim from an invented runbook section.",
        "confidence": 0.8,
        "evidence": [
            {"source": f"{SOURCE}#Not A Real Heading", "detail": "invented"}
        ],
        "actions": [{"action": "restart"}],
    }
    gate = evidence_gate(results=[_result(0.8)], dense_top_score=0.8)
    outcome = apply_evidence_policy(diagnosis, gate=gate, root=corpus)
    assert outcome["diagnosis"]["evidence"] == []
    assert outcome["diagnosis"]["status"] == "insufficient_evidence"
    assert outcome["evidence_policy"]["gate_forced"] is False


def test_is_runbook_citation():
    assert is_runbook_citation("runbooks/kubernetes/pod-pending.md#Resolution")
    assert is_runbook_citation("docs/architecture.md#Data flow")
    assert not is_runbook_citation("query_metrics: up")
    assert not is_runbook_citation("k8s_describe: pod/pending-cpu")
    assert not is_runbook_citation("")


def test_corpus_index_refreshes_when_files_change(corpus):
    first = build_corpus_index(root=corpus)
    assert "Pod Pending Runbook > Variant B: nodeSelector / taint mismatch > Resolution" in first.section_paths[SOURCE]
    target = corpus / "runbooks" / "kubernetes" / "pod-pending.md"
    target.write_text(POD_MD + "\n## New Heading\n\nNew body.\n", encoding="utf-8")
    second = build_corpus_index(root=corpus)
    assert "Pod Pending Runbook > New Heading" in second.section_paths[SOURCE]
    assert validate_citation(f"{SOURCE}#New Heading", root=corpus)["valid"]
