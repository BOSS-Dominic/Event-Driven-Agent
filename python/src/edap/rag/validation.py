"""Real citation validation, evidence-quote support and online evidence gating.

Two independent checks are provided so the agent/tool layer can rely on facts
rather than the model's own citation claims:

1. **Structural citation validation** — a cited ``file#section`` must resolve to
   a real corpus file and a real Markdown heading (chunk) in that file. The
   resolver is the same one used by the RAGAS evidence reconstruction: exact
   heading path, then a ``>``-separated path suffix, then a leaf heading, with
   case-insensitive fallbacks and ambiguity disambiguation using the other
   citations in the same diagnosis. A citation that points at a non-existent
   file/section is reported invalid with a reason.
2. **Evidence-quote support** (optional) — when a quote/detail is supplied (for
   example the ``detail`` of a runbook ``Evidence`` item), the cited section's
   token set must cover at least ``min_quote_overlap`` (default 0.5) of the
   quote's content tokens. A structurally valid citation whose quote is not
   supported is flagged ``supported=False``.

Low-score / no-citation gate:
- ``evidence_gate(results, dense_top_score=...)`` compares the best dense
  cosine score against ``RAG_GATE_MIN_SCORE`` (default 0.45; ``0`` disables the
  threshold) and returns ``status="ok"`` or ``status="insufficient_evidence"``
  with an explicit ``action`` (``allow`` / ``force_insufficient_evidence``).
- ``apply_evidence_policy(diagnosis_dict, gate, ...)`` applies the decision to a
  Diagnosis-shaped dict: it drops unsupported runbook citations (invalid file /
  heading or low evidence-quote overlap) and, when the gate says the corpus had
  insufficient evidence (or ``require_citations=True`` and the diagnosis cites
  no runbook at all), forces ``status="insufficient_evidence"``, clears proposed
  actions and lowers confidence. It returns a new dict and a report; it never
  mutates the input.

Nothing here imports the agent or its schemas: the helpers operate on plain
dicts/lists so the agent owner can call them from ``agent.py`` without a
circular import.
"""
from __future__ import annotations

import copy
import os
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from edap.rag.chunking import Chunk, build_chunks, iter_corpus_files
from edap.rag.hybrid import tokenize
from edap.rag.paths import corpus_paths, find_repo_root

DEFAULT_MIN_QUOTE_OVERLAP = 0.5
# Calibrated on the 2026-12-20 hybrid comparison (39 in-corpus queries, 6
# out-of-corpus negatives): in-corpus dense top scores were 0.5515..0.8394;
# 0.45 gates 5/6 negatives (billing 0.419, postgres 0.338, quantum 0.275,
# vacation 0.141, sourdough 0.111) and 0/39 in-corpus queries, leaving the
# 0.10-margin worst case (neg-rag-gap 0.535 stays above); 0.50 would leave only
# a 0.05 margin. Override with RAG_GATE_MIN_SCORE.
DEFAULT_GATE_MIN_SCORE = 0.45
# A runbook evidence item is "source#section" where source ends in ".md".
_RUNBOOK_SOURCE_HINTS = (".md#",)


# ---------------------------------------------------------------------------
# Corpus index (cached; rebuilt when any corpus file mtime/size changes)
# ---------------------------------------------------------------------------
@dataclass
class _CorpusIndex:
    root: Path
    fingerprint: tuple[tuple[str, int, int], ...]
    chunks_by_source: dict[str, list[Chunk]]
    section_paths: dict[str, list[str]]
    section_texts: dict[tuple[str, str], str]
    section_tokens: dict[tuple[str, str], set[str]]
    chunk_ids_by_section: dict[tuple[str, str], list[str]]


_CACHE_LOCK = threading.Lock()
_CACHE: dict[tuple[str, tuple[str, ...]], _CorpusIndex] = {}


def _fingerprint(root: Path, paths: tuple[str, ...]) -> tuple[tuple[str, int, int], ...]:
    rows: list[tuple[str, int, int]] = []
    for path in iter_corpus_files(root, paths):
        try:
            stat = path.stat()
        except OSError:
            continue
        rows.append((str(path.resolve()), stat.st_mtime_ns, stat.st_size))
    return tuple(rows)


def build_corpus_index(
    root: str | Path | None = None, paths: Iterable[str] | None = None
) -> _CorpusIndex:
    """Return a cached index of the corpus chunks grouped by source/section."""
    repo = Path(root).resolve() if root else find_repo_root()
    corpus = tuple(paths) if paths is not None else corpus_paths()
    key = (str(repo), corpus)
    fingerprint = _fingerprint(repo, corpus)
    with _CACHE_LOCK:
        cached = _CACHE.get(key)
        if cached is not None and cached.fingerprint == fingerprint:
            return cached
    chunks = build_chunks(repo, paths=corpus)
    chunks_by_source: dict[str, list[Chunk]] = {}
    section_paths: dict[str, list[str]] = {}
    section_texts: dict[tuple[str, str], str] = {}
    section_tokens: dict[tuple[str, str], set[str]] = {}
    chunk_ids_by_section: dict[tuple[str, str], list[str]] = {}
    for chunk in chunks:
        chunks_by_source.setdefault(chunk.source, []).append(chunk)
        if chunk.section_path not in section_paths.setdefault(chunk.source, []):
            section_paths[chunk.source].append(chunk.section_path)
        section_key = (chunk.source, chunk.section_path)
        section_texts[section_key] = (
            section_texts.get(section_key, "") + "\n\n" + chunk.text
            if section_key in section_texts
            else chunk.text
        )
        chunk_ids_by_section.setdefault(section_key, []).append(chunk.chunk_id)
    for section_key, text in section_texts.items():
        section_tokens[section_key] = set(tokenize(text))
    index = _CorpusIndex(
        root=repo,
        fingerprint=fingerprint,
        chunks_by_source=chunks_by_source,
        section_paths=section_paths,
        section_texts=section_texts,
        section_tokens=section_tokens,
        chunk_ids_by_section=chunk_ids_by_section,
    )
    with _CACHE_LOCK:
        _CACHE[key] = index
    return index


# ---------------------------------------------------------------------------
# Resolution helpers
# ---------------------------------------------------------------------------
def _normalize_source(source: str) -> str:
    value = (source or "").strip().replace("\\", "/")
    while value.startswith("./"):
        value = value[2:]
    return value.strip("/")


def _resolve_source(
    index: _CorpusIndex, source: str
) -> tuple[str | None, str, list[str]]:
    normalized = _normalize_source(source)
    if normalized in index.chunks_by_source:
        return normalized, "exact", [normalized]
    suffix = [
        candidate
        for candidate in index.chunks_by_source
        if candidate.endswith("/" + normalized)
    ]
    if len(suffix) == 1:
        return suffix[0], "source_suffix", suffix
    if len(suffix) > 1:
        return None, "ambiguous_source", suffix
    return None, "missing_source", []


def _resolve_section(
    index: _CorpusIndex, source: str, ref: str
) -> tuple[list[str], str]:
    paths = index.section_paths.get(source, [])
    ref = (ref or "").strip()
    if not ref:
        return [], "empty_section"
    exact = [path for path in paths if path == ref]
    if exact:
        return exact, "exact_path"
    suffix = [path for path in paths if path.endswith(" > " + ref)]
    if suffix:
        return suffix, "path_suffix"
    leaf = [path for path in paths if path.split(" > ")[-1] == ref]
    if leaf:
        return leaf, "leaf_heading"
    ref_lower = ref.casefold()
    exact_ci = [path for path in paths if path.casefold() == ref_lower]
    if exact_ci:
        return exact_ci, "exact_path_ci"
    suffix_ci = [path for path in paths if path.casefold().endswith(" > " + ref_lower)]
    if suffix_ci:
        return suffix_ci, "path_suffix_ci"
    leaf_ci = [path for path in paths if path.split(" > ")[-1].casefold() == ref_lower]
    if leaf_ci:
        return leaf_ci, "leaf_heading_ci"
    return [], "missing_section"


def _quote_overlap(
    index: _CorpusIndex, source: str, paths: list[str], quote: str | None
) -> tuple[float | None, str | None]:
    """Best token-coverage of the quote by any candidate section."""
    if not quote or not quote.strip():
        return None, None
    quote_tokens = set(tokenize(quote))
    if not quote_tokens:
        return None, None
    best_overlap = 0.0
    best_path: str | None = None
    for path in paths:
        section_tokens = index.section_tokens.get((source, path), set())
        overlap = len(quote_tokens & section_tokens) / len(quote_tokens)
        if overlap > best_overlap or best_path is None:
            best_overlap = overlap
            best_path = path
    return round(best_overlap, 4), best_path


def _narrow_ambiguous(
    index: _CorpusIndex,
    parsed: list[tuple[str, str, str | None, list[str], str]],
) -> list[list[str]]:
    """Disambiguate leaf headings using the other (unambiguous) refs.

    ``parsed`` rows are ``(source_key, raw_source, section, matched_paths, via)``.
    A leaf like ``Resolution`` exists under both runbook variants; if another
    citation resolves to ``... > Variant A: ...``, the ambiguous leaf is narrowed
    to paths nested under that hint. Falls back to all candidates when no hint
    applies (the citation stays valid but ambiguous).
    """
    hints: list[tuple[str, str]] = []
    for source_key, _raw_source, _ref, paths, _via in parsed:
        if len(paths) != 1:
            continue
        hints.append((source_key, paths[0]))
    narrowed: list[list[str]] = []
    for source_key, _raw_source, _ref, paths, _via in parsed:
        if len(paths) <= 1:
            narrowed.append(paths)
            continue
        hinted = [
            path
            for path in paths
            if any(
                hint_source == source_key
                and (path == hint_path or path.startswith(hint_path + " > "))
                for hint_source, hint_path in hints
            )
        ]
        narrowed.append(hinted or paths)
    return narrowed


# ---------------------------------------------------------------------------
# Public validation API
# ---------------------------------------------------------------------------
def validate_citations(
    citations: Iterable[str],
    quotes: Iterable[str | None] | None = None,
    *,
    root: str | Path | None = None,
    paths: Iterable[str] | None = None,
    min_quote_overlap: float = DEFAULT_MIN_QUOTE_OVERLAP,
) -> dict[str, Any]:
    """Validate ``file#section`` citations against the real corpus.

    Returns a JSON-friendly report; ``all_valid`` is structural validity, while
    ``all_supported`` additionally requires the optional quote to be covered by
    the cited section. Each result records the resolved section path(s), chunk
    ids, resolution method and quote overlap.
    """
    refs = [str(citation) for citation in citations]
    if quotes is None:
        quote_list: list[str | None] = [None] * len(refs)
    else:
        quote_list = [None if quote is None else str(quote) for quote in quotes]
        if len(quote_list) < len(refs):
            quote_list.extend([None] * (len(refs) - len(quote_list)))
        quote_list = quote_list[: len(refs)]

    index = build_corpus_index(root=root, paths=paths)
    parsed: list[tuple[str, str, str | None, list[str], str]] = []
    structural: list[dict[str, Any]] = []
    for citation in refs:
        raw = citation.strip()
        source_raw, separator, section_raw = raw.partition("#")
        source_raw = source_raw.strip()
        section_raw = section_raw.strip()
        if not separator:
            structural.append(
                {
                    "citation": citation,
                    "valid": False,
                    "supported": False,
                    "reason": "missing_separator: expected 'file.md#section'",
                    "source": _normalize_source(source_raw),
                    "section": "",
                    "resolved_via": "missing_separator",
                    "source_via": "n/a",
                    "section_paths": [],
                    "chunk_ids": [],
                    "ambiguous": False,
                }
            )
            parsed.append(("", citation, None, [], "missing_separator"))
            continue
        if not source_raw or not section_raw:
            structural.append(
                {
                    "citation": citation,
                    "valid": False,
                    "supported": False,
                    "reason": "empty_source_or_section",
                    "source": _normalize_source(source_raw),
                    "section": section_raw,
                    "resolved_via": "empty_source_or_section",
                    "source_via": "n/a",
                    "section_paths": [],
                    "chunk_ids": [],
                    "ambiguous": False,
                }
            )
            parsed.append(("", citation, None, [], "empty_source_or_section"))
            continue
        source_key, source_via, _sources = _resolve_source(index, source_raw)
        if source_key is None:
            reason = (
                "ambiguous_source: matches multiple corpus files"
                if source_via == "ambiguous_source"
                else f"missing_source: {source_raw!r} is not in the corpus"
            )
            structural.append(
                {
                    "citation": citation,
                    "valid": False,
                    "supported": False,
                    "reason": reason,
                    "source": _normalize_source(source_raw),
                    "section": section_raw,
                    "resolved_via": source_via,
                    "source_via": source_via,
                    "section_paths": [],
                    "chunk_ids": [],
                    "ambiguous": False,
                }
            )
            parsed.append(("", citation, None, [], source_via))
            continue
        paths_found, via = _resolve_section(index, source_key, section_raw)
        structural.append(
            {
                "citation": citation,
                "valid": bool(paths_found),
                "supported": False,  # filled after quote + disambiguation
                "reason": "ok"
                if paths_found
                else f"missing_section: heading {section_raw!r} not found in {source_key}",
                "source": source_key,
                "section": section_raw,
                "resolved_via": via,
                "source_via": source_via,
                "section_paths": paths_found,
                "chunk_ids": [
                    chunk_id
                    for path in paths_found
                    for chunk_id in index.chunk_ids_by_section.get((source_key, path), [])
                ],
                "ambiguous": len(paths_found) > 1,
            }
        )
        parsed.append((source_key, citation, section_raw, paths_found, via))

    # Disambiguate leaf headings using the other refs in the same diagnosis.
    narrowed = _narrow_ambiguous(index, parsed)
    results: list[dict[str, Any]] = []
    for position, entry in enumerate(structural):
        source_key, _citation, section_raw, _paths, _via = parsed[position]
        candidate_paths = narrowed[position] if source_key else []
        if candidate_paths and candidate_paths != entry["section_paths"]:
            entry["section_paths"] = candidate_paths
            entry["chunk_ids"] = [
                chunk_id
                for path in candidate_paths
                for chunk_id in index.chunk_ids_by_section.get((source_key, path), [])
            ]
            entry["ambiguous"] = len(candidate_paths) > 1
        quote = quote_list[position]
        if entry["valid"] and source_key:
            overlap, best_path = _quote_overlap(index, source_key, candidate_paths, quote)
            entry["quote_overlap"] = overlap
            entry["best_section_path"] = best_path
            if overlap is None:
                entry["quote_supported"] = None
                entry["supported"] = True
            else:
                entry["quote_supported"] = overlap >= float(min_quote_overlap)
                entry["supported"] = bool(entry["quote_supported"])
                if not entry["supported"]:
                    entry["reason"] = (
                        f"quote_not_supported: overlap {overlap:.2f} < {float(min_quote_overlap):.2f}"
                    )
        else:
            entry["quote_overlap"] = None
            entry["best_section_path"] = None
            entry["quote_supported"] = None
            entry["supported"] = False
        results.append(entry)

    invalid = [item for item in results if not item["valid"]]
    unsupported = [item for item in results if not item["supported"]]
    return {
        "checked": len(results),
        "valid": len(results) - len(invalid),
        "supported": len(results) - len(unsupported),
        "all_valid": not invalid,
        "all_supported": not unsupported,
        "min_quote_overlap": float(min_quote_overlap),
        "invalid": invalid,
        "unsupported": unsupported,
        "results": results,
    }


def validate_citation(
    citation: str,
    quote: str | None = None,
    *,
    root: str | Path | None = None,
    paths: Iterable[str] | None = None,
    min_quote_overlap: float = DEFAULT_MIN_QUOTE_OVERLAP,
) -> dict[str, Any]:
    """Validate one citation; returns the single result record (plus report)."""
    report = validate_citations(
        [citation],
        [quote] if quote is not None else None,
        root=root,
        paths=paths,
        min_quote_overlap=min_quote_overlap,
    )
    result = report["results"][0]
    return {
        **result,
        "report": {
            "checked": report["checked"],
            "valid": report["valid"],
            "supported": report["supported"],
            "all_valid": report["all_valid"],
            "all_supported": report["all_supported"],
        },
    }


def is_runbook_citation(source: str) -> bool:
    """True for ``file.md#section`` evidence sources (runbook/document cites)."""
    value = (source or "").strip()
    return any(hint in value for hint in _RUNBOOK_SOURCE_HINTS)


def validate_evidence_entries(
    evidence: Iterable[dict[str, Any]] | Iterable[Any],
    *,
    root: str | Path | None = None,
    min_quote_overlap: float = DEFAULT_MIN_QUOTE_OVERLAP,
) -> dict[str, Any]:
    """Validate the runbook citations inside a Diagnosis ``evidence`` list.

    Non-runbook evidence (tool observations such as ``query_metrics: ...``) is
    counted but not structurally validated. Runbook entries are validated using
    their ``detail`` as the evidence quote.
    """
    entries: list[dict[str, Any]] = []
    for item in evidence:
        if isinstance(item, dict):
            entries.append(item)
        else:
            entries.append(
                {"source": getattr(item, "source", ""), "detail": getattr(item, "detail", "")}
            )
    citations: list[str] = []
    quotes: list[str] = []
    for entry in entries:
        source = str(entry.get("source", ""))
        if is_runbook_citation(source):
            citations.append(source)
            quotes.append(str(entry.get("detail", "")))
    report = validate_citations(
        citations,
        quotes,
        root=root,
        min_quote_overlap=min_quote_overlap,
    )
    report["runbook_citations"] = len(citations)
    report["tool_evidence"] = len(entries) - len(citations)
    return report


def drop_unsupported_citations(
    citations: Iterable[str],
    quotes: Iterable[str | None] | None = None,
    *,
    root: str | Path | None = None,
    min_quote_overlap: float = DEFAULT_MIN_QUOTE_OVERLAP,
) -> dict[str, Any]:
    """Split citations into ``kept`` (supported) and ``dropped`` (unsupported)."""
    report = validate_citations(
        citations,
        quotes,
        root=root,
        min_quote_overlap=min_quote_overlap,
    )
    kept: list[str] = []
    dropped: list[dict[str, Any]] = []
    for item in report["results"]:
        if item["supported"]:
            kept.append(item["citation"])
        else:
            dropped.append(item)
    return {"kept": kept, "dropped": dropped, "report": report}


# ---------------------------------------------------------------------------
# Online evidence gate
# ---------------------------------------------------------------------------
def gate_min_score() -> float:
    raw = os.getenv("RAG_GATE_MIN_SCORE", str(DEFAULT_GATE_MIN_SCORE)).strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        return DEFAULT_GATE_MIN_SCORE


def gate_enabled() -> bool:
    return os.getenv("RAG_GATE_ENABLED", "true").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def _dense_score_of(item: Any) -> float | None:
    if isinstance(item, dict):
        value = item.get("dense_score")
        if value is None:
            value = item.get("score")
    else:
        value = getattr(item, "dense_score", None)
        if value is None:
            value = getattr(item, "score", None)
    try:
        return None if value is None else float(value)
    except (TypeError, ValueError):
        return None


def evidence_gate(
    results: Iterable[Any] | None = None,
    *,
    dense_top_score: float | None = None,
    min_score: float | None = None,
    query: str | None = None,
) -> dict[str, Any]:
    """Decide whether retrieved evidence is strong enough to answer from.

    Uses the **dense cosine** score (not the RRF fused score): the best dense
    score of the candidate pool when the store reports it, otherwise the best
    dense score among the returned results. A score below ``min_score`` (or no
    results at all) yields ``status="insufficient_evidence"`` with
    ``action="force_insufficient_evidence"``; the caller may then set the
    Diagnosis status accordingly (see :func:`apply_evidence_policy`).
    """
    threshold = gate_min_score() if min_score is None else max(0.0, float(min_score))
    items = list(results) if results is not None else []
    scores = [score for score in (_dense_score_of(item) for item in items) if score is not None]
    top = dense_top_score if dense_top_score is not None else (max(scores) if scores else None)
    base: dict[str, Any] = {
        "status": "ok",
        "allow": True,
        "action": "allow",
        "reason": "score_above_threshold",
        "top_score": None if top is None else round(float(top), 4),
        "min_score": round(threshold, 4),
        "threshold": round(threshold, 4),
        "results": len(items),
        "query": query,
    }
    if not gate_enabled():
        return {**base, "status": "disabled", "reason": "gate_disabled"}
    if not items or top is None:
        return {
            **base,
            "status": "insufficient_evidence",
            "allow": False,
            "action": "force_insufficient_evidence",
            "reason": "no_results",
        }
    if threshold > 0.0 and float(top) < threshold:
        return {
            **base,
            "status": "insufficient_evidence",
            "allow": False,
            "action": "force_insufficient_evidence",
            "reason": "low_score",
            "margin": round(float(top) - threshold, 4),
        }
    return base


def apply_evidence_policy(
    diagnosis: dict[str, Any],
    *,
    gate: dict[str, Any] | None = None,
    root: str | Path | None = None,
    min_quote_overlap: float = DEFAULT_MIN_QUOTE_OVERLAP,
    require_citations: bool = False,
) -> dict[str, Any]:
    """Apply citation validation + the evidence gate to a Diagnosis-shaped dict.

    - Unsupported runbook evidence items (non-existent file/heading, or evidence
      quote overlap below ``min_quote_overlap``) are dropped from ``evidence``.
    - Tool evidence items are never dropped here.
    - If the gate says ``insufficient_evidence``, or ``require_citations`` is set
      and no runbook citation survived, or dropping citations leaves a
      ``diagnosed`` result with no evidence at all, the diagnosis is forced to
      ``status="insufficient_evidence"`` with empty ``actions``, lowered
      confidence and ``requires_approval=True``.
    - All other fields are preserved. The input dict is not mutated.

    Returns ``{"diagnosis": <new dict>, "evidence_policy": {...report...}}``.
    """
    original = copy.deepcopy(diagnosis)
    policy: dict[str, Any] = {
        "gate": gate,
        "citations_valid": True,
        "citations_supported": True,
        "checked": 0,
        "kept_citations": [],
        "dropped_citations": [],
        "checks": [],
        "status_before": original.get("status"),
        "status_after": original.get("status"),
        "gate_forced": False,
        "no_citation_forced": False,
        "require_citations": bool(require_citations),
    }

    evidence = original.get("evidence") or []
    kept_evidence: list[Any] = []
    citations: list[str] = []
    quotes: list[str] = []
    citation_positions: list[int] = []
    for position, entry in enumerate(evidence):
        source = str(entry.get("source", "")) if isinstance(entry, dict) else str(getattr(entry, "source", ""))
        if is_runbook_citation(source):
            citations.append(source)
            quotes.append(
                str(entry.get("detail", "")) if isinstance(entry, dict) else str(getattr(entry, "detail", ""))
            )
            citation_positions.append(position)
    report = validate_citations(
        citations,
        quotes,
        root=root,
        min_quote_overlap=min_quote_overlap,
    )
    policy["citations_valid"] = report["all_valid"]
    policy["citations_supported"] = report["all_supported"]
    policy["checked"] = report["checked"]
    policy["checks"] = report["results"]
    supported_by_position = {
        citation_positions[index]: item["supported"]
        for index, item in enumerate(report["results"])
    }
    dropped: list[dict[str, Any]] = []
    for position, entry in enumerate(evidence):
        if position in supported_by_position:
            if supported_by_position[position]:
                kept_evidence.append(entry)
                policy["kept_citations"].append(
                    str(entry.get("source", "")) if isinstance(entry, dict) else str(getattr(entry, "source", ""))
                )
            else:
                dropped.append(report["results"][citation_positions.index(position)])
        else:
            kept_evidence.append(entry)
    policy["dropped_citations"] = dropped
    original["evidence"] = kept_evidence

    citations_surviving = len(policy["kept_citations"])
    gate_blocks = bool(gate) and not bool(gate.get("allow", True))
    no_citation = bool(require_citations) and citations_surviving == 0
    no_evidence = original.get("status") == "diagnosed" and not kept_evidence

    if gate_blocks:
        policy["gate_forced"] = True
    if no_citation:
        policy["no_citation_forced"] = True
    if gate_blocks or no_citation or no_evidence:
        original["status"] = "insufficient_evidence"
        original["actions"] = []
        original["requires_approval"] = True
        try:
            confidence = float(original.get("confidence", 0.0))
        except (TypeError, ValueError):
            confidence = 0.0
        original["confidence"] = round(min(confidence, 0.2), 4)
    policy["status_after"] = original.get("status")
    return {"diagnosis": original, "evidence_policy": policy}


__all__ = [
    "DEFAULT_GATE_MIN_SCORE",
    "DEFAULT_MIN_QUOTE_OVERLAP",
    "apply_evidence_policy",
    "build_corpus_index",
    "drop_unsupported_citations",
    "evidence_gate",
    "gate_enabled",
    "gate_min_score",
    "is_runbook_citation",
    "validate_citation",
    "validate_citations",
    "validate_evidence_entries",
]
