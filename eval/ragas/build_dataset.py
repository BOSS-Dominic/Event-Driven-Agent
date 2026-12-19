"""Build the top-k/parity query set and the RAGAS sample set.

Inputs (all read-only):
  - the real Markdown corpus (runbooks/, reports/, docs/architecture.md)
  - python/tests/test_rag_search_integration.py::CASES (the 17 RAG test queries)
  - scenarios/scenarios.yaml (expected runbook + reference root cause)
  - eval/results/agent_runs.jsonl (E2-final RAG-on answers)
  - eval/data/live/<scenario>/incidents_{on,off}.json (the original alert)

Outputs:
  - eval/ragas/queries_topk.json  (17 test queries + 16 real agent queries)
  - eval/ragas/samples.json       (24 RAG-on E2 answers: the original 12 baseline
                                    samples + 12 expansion samples covering the
                                    remaining scenarios/arms/rounds; contexts are
                                    reconstructed cited-runbook + evidence)

The first 12 samples are byte-for-byte the 2026-12-19 baseline selection, so
`run_ragas.py --limit 12` reproduces the n=12 subset; the 12 expansion samples
follow. Rebuilt on 2026-12-20 against the current 217-chunk corpus.

Run with the project venv:
    .venv/Scripts/python.exe eval/ragas/build_dataset.py
"""
from __future__ import annotations

import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "python" / "src"))
sys.path.insert(0, str(REPO / "python" / "tests"))

from edap.rag.chunking import build_chunks
from edap.rag.paths import find_repo_root

# The 17 retrieval queries used by the RAG test suite (single source of truth).
from test_rag_search_integration import CASES

RUN_VERSION = "2026-12-20"
OUT_DIR = REPO / "eval" / "ragas"

# Original 12 baseline samples (2026-12-19): all 8 fault classes, both
# aggregation arms, rounds 1-2. For aggregation-off tasks the harness scores
# incidents[0], so we use incidents[0] here too.
RAGAS_SAMPLES_BASELINE_12: list[tuple[str, str, int]] = [
    ("pending-01", "agg_on_rag_on", 1),
    ("pending-02", "agg_off_rag_on", 2),
    ("crashloop-01", "agg_on_rag_on", 1),
    ("crashloop-02", "agg_off_rag_on", 2),
    ("oom-01", "agg_on_rag_on", 2),
    ("oom-02", "agg_off_rag_on", 1),
    ("imagepull-01", "agg_on_rag_on", 1),
    ("pvc-01", "agg_off_rag_on", 1),
    ("lag-01", "agg_on_rag_on", 2),
    ("lag-02", "agg_off_rag_on", 2),
    ("ttft-02", "agg_on_rag_on", 1),
    ("http5xx-02", "agg_off_rag_on", 1),
]

# Expansion 12 (2026-12-20): the opposite aggregation arm for 8 baseline
# scenarios at round 3, plus the 4 scenarios not covered by the baseline
# (imagepull-02, pvc-02, ttft-01, http5xx-01). Together with the baseline this
# covers all 16 E2 scenarios, both RAG-on arms (12/12), and rounds 1, 2 and 3
# (8 samples each). Selection is fixed by design, not filtered on citation hit.
RAGAS_SAMPLES_EXPANSION_12: list[tuple[str, str, int]] = [
    ("pending-01", "agg_off_rag_on", 3),
    ("pending-02", "agg_on_rag_on", 3),
    ("crashloop-01", "agg_off_rag_on", 3),
    ("crashloop-02", "agg_on_rag_on", 3),
    ("oom-01", "agg_off_rag_on", 3),
    ("oom-02", "agg_on_rag_on", 3),
    ("imagepull-01", "agg_off_rag_on", 3),
    ("pvc-01", "agg_on_rag_on", 3),
    ("imagepull-02", "agg_off_rag_on", 2),
    ("pvc-02", "agg_on_rag_on", 2),
    ("ttft-01", "agg_off_rag_on", 1),
    ("http5xx-01", "agg_on_rag_on", 2),
]

# 24 samples: baseline 12 first (so --limit 12 reproduces the n=12 subset).
RAGAS_SAMPLES: list[tuple[str, str, int, str]] = [
    (*sample, "baseline_n12") for sample in RAGAS_SAMPLES_BASELINE_12
] + [(*sample, "expansion_n12") for sample in RAGAS_SAMPLES_EXPANSION_12]

def _is_citation(source: str) -> bool:
    return ".md#" in source


def _raw_ref(source: str) -> tuple[str, str]:
    file_part, _, section_part = source.partition("#")
    return file_part.strip(), section_part.strip()


def _paths_for_ref(
    chunks_by_source: dict[str, list[Any]], source: str, ref: str
) -> list[str]:
    """Resolve a cited ``file#section`` to full section paths in the corpus.

    The agent cites either a full heading path ("Runbook > Variant A > Resolution"),
    a shortened path without the document title ("Variant A > Resolution"), or a
    leaf heading ("Resolution"). Resolution order: exact path, path suffix, leaf.
    """
    candidates = chunks_by_source.get(source, [])
    paths = list(dict.fromkeys(chunk.section_path for chunk in candidates))
    exact = [path for path in paths if path == ref]
    if exact:
        return exact
    suffix = [path for path in paths if path.endswith(" > " + ref)]
    if suffix:
        return suffix
    return [path for path in paths if path.split(" > ")[-1] == ref]


def resolve_citations(
    chunks_by_source: dict[str, list[Any]], refs: list[str]
) -> tuple[list[str], list[dict[str, str]]]:
    """Resolve all cited refs of one diagnosis, disambiguating leaf headings.

    A leaf like ``Resolution`` exists under both variants of a runbook. When the
    task reported ambiguous refs, we first resolve unambiguous refs to get
    variant hints, then keep only ambiguous candidates nested under a hinted
    variant (falling back to all candidates if there is no unique hint).
    Returns ``(resolved_section_paths, resolved_records)``.
    """
    parsed = [_raw_ref(ref) for ref in refs]
    direct: dict[int, list[str]] = {}
    ambiguous: list[int] = []
    for index, (source, ref) in enumerate(parsed):
        paths = _paths_for_ref(chunks_by_source, source, ref)
        direct[index] = paths
        if len(paths) > 1:
            ambiguous.append(index)

    hints: list[tuple[str, str]] = []
    for index, (source, ref) in enumerate(parsed):
        if index in ambiguous:
            continue
        for path in direct[index]:
            if path.split(" > ")[-1] != ref:
                hints.append((source, path))
            else:
                hints.append((source, path))

    for index in ambiguous:
        source, ref = parsed[index]
        hinted: list[str] = []
        for hint_source, hint_path in hints:
            if hint_source != source:
                continue
            for path in direct[index]:
                if path == hint_path or path.startswith(hint_path + " > "):
                    hinted.append(path)
        hinted = list(dict.fromkeys(hinted))
        if hinted:
            direct[index] = hinted

    resolved_paths: list[str] = []
    records: list[dict[str, str]] = []
    for index, (source, ref) in enumerate(parsed):
        for path in direct[index]:
            if path not in resolved_paths:
                resolved_paths.append(path)
            records.append(
                {
                    "source": source,
                    "raw_ref": ref,
                    "section_path": path,
                    "citation": f"{source}#{path.split(' > ')[-1]}",
                }
            )
    return resolved_paths, records


def section_text(chunks: list[Any]) -> str:
    return "\n\n".join(chunk.text for chunk in chunks)


def build_query_set(chunks_by_source: dict[str, list[Any]]) -> dict[str, Any]:
    scenarios = yaml.safe_load((REPO / "scenarios" / "scenarios.yaml").read_text("utf-8"))
    by_id = {scenario["id"]: scenario for scenario in scenarios["scenarios"]}
    rows = [
        json.loads(line)
        for line in (REPO / "eval" / "results" / "agent_runs.jsonl")
        .read_text("utf-8")
        .splitlines()
        if line.strip()
    ]

    queries: list[dict[str, Any]] = []
    for index, (query, expected_source) in enumerate(CASES, start=1):
        queries.append(
            {
                "id": f"test-{index:02d}",
                "subset": "test",
                "query": query,
                "expected_source": expected_source,
                "expected_citations": [],
                "expected_section_paths": [],
                "origin": "python/tests/test_rag_search_integration.py::CASES",
            }
        )

    for scenario_id, scenario in by_id.items():
        candidates = [
            row
            for row in rows
            if row.get("rag")
            and row["scenario_id"] == scenario_id
            and row["arm"] == "agg_on_rag_on"
            and row["round"] == 1
        ]
        if not candidates:
            raise SystemExit(f"no RAG-on task for {scenario_id}")
        row = candidates[0]
        incident = row["incidents"][0]
        search_queries = [
            entry["args"]["query"]
            for entry in incident["tool_log"]
            if entry.get("tool") == "search_runbook" and entry.get("ok")
        ]
        if not search_queries:
            raise SystemExit(f"no search_runbook query for {scenario_id}")
        refs = [
            entry["source"]
            for entry in incident["diagnosis"]["evidence"]
            if _is_citation(entry["source"])
        ]
        resolved_paths, _ = resolve_citations(chunks_by_source, refs)
        queries.append(
            {
                "id": f"agent-{scenario_id}",
                "subset": "agent_e2",
                "query": search_queries[0],
                "expected_source": scenario["expected_runbook"],
                "expected_citations": refs,
                "expected_section_paths": resolved_paths,
                "scenario_id": scenario_id,
                "arm": row["arm"],
                "round": row["round"],
                "origin": "eval/results/agent_runs.jsonl (E2-final, RAG-on)",
            }
        )
    return {
        "version": RUN_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "description": (
            "Top-k/parity query set: the 17 RAG integration-test queries plus one "
            "real search_runbook query per E2 scenario (expected source = scenario "
            "expected_runbook; expected citations = runbook citations in the E2 answer)."
        ),
        "queries": queries,
    }


def build_samples(chunks_by_source: dict[str, list[Any]]) -> dict[str, Any]:
    scenarios = yaml.safe_load((REPO / "scenarios" / "scenarios.yaml").read_text("utf-8"))
    by_id = {scenario["id"]: scenario for scenario in scenarios["scenarios"]}
    rows = [
        json.loads(line)
        for line in (REPO / "eval" / "results" / "agent_runs.jsonl")
        .read_text("utf-8")
        .splitlines()
        if line.strip()
    ]
    samples: list[dict[str, Any]] = []
    for scenario_id, arm, round_number, sample_group in RAGAS_SAMPLES:
        scenario = by_id[scenario_id]
        matches = [
            row
            for row in rows
            if row["scenario_id"] == scenario_id
            and row["arm"] == arm
            and int(row["round"]) == round_number
        ]
        if not matches:
            raise SystemExit(f"missing task {scenario_id} {arm} r{round_number}")
        row = matches[0]
        incident = row["incidents"][0]
        diagnosis = incident["diagnosis"]
        evidence = diagnosis["evidence"]

        aggregate = "on" if row["aggregation"] == "on" else "off"
        incident_file = (
            REPO / "eval" / "data" / "live" / scenario_id / f"incidents_{aggregate}.json"
        )
        live = json.loads(incident_file.read_text("utf-8"))
        payload: dict[str, Any] = {}
        for entry in live.get("incidents", []):
            if entry.get("incident_id") == incident["incident_id"]:
                payload = entry.get("event", {}).get("payload", {}) or {}
                break
        annotations = payload.get("annotations", {}) or {}
        alertname = (
            payload.get("alertname")
            or (payload.get("labels") or {}).get("alertname")
            or scenario["expected_alert"]
        )
        summary = annotations.get("summary") or ""
        description = annotations.get("description") or ""
        details = "; ".join(part for part in (summary, description) if part)
        user_input = (
            f"Alert {alertname} fired: {details}. "
            "Diagnose the root cause of this incident and recommend remediation."
            if details
            else f"Alert {alertname} fired for incident type {incident.get('type')}. "
            "Diagnose the root cause of this incident and recommend remediation."
        )

        cited_refs = [entry["source"] for entry in evidence if _is_citation(entry["source"])]
        resolved_paths, resolved_records = resolve_citations(chunks_by_source, cited_refs)

        # Contexts in the order the agent cited them: cited corpus sections
        # (full section text, all chunks of that heading path) and the observed
        # evidence items (Kubernetes/Prometheus/tool observations).
        contexts: list[str] = []
        context_meta: list[dict[str, Any]] = []
        seen_sections: set[str] = set()
        for entry in evidence:
            source = entry["source"]
            detail = entry.get("detail", "")
            if _is_citation(source):
                file_part, _, ref = source.partition("#")
                for path in _paths_for_ref(chunks_by_source, file_part.strip(), ref.strip()):
                    if path in seen_sections:
                        continue
                    matching = [
                        chunk
                        for chunk in chunks_by_source.get(file_part.strip(), [])
                        if chunk.section_path == path
                    ]
                    seen_sections.add(path)
                    text = section_text(matching)
                    contexts.append(f"[cited section] {file_part}#{path}\n{text}")
                    context_meta.append(
                        {
                            "kind": "cited_section",
                            "source": file_part,
                            "section_path": path,
                            "citation": f"{file_part}#{path.split(' > ')[-1]}",
                            "chars": len(text),
                            "chunks": len(matching),
                        }
                    )
            else:
                text = f"[observed evidence] {source}\n{detail}"
                contexts.append(text)
                context_meta.append(
                    {
                        "kind": "observed_evidence",
                        "source": source,
                        "chars": len(text),
                    }
                )

        root_cause = (diagnosis.get("root_cause") or "").strip()
        suggestion = (diagnosis.get("suggestion") or "").strip()
        response = root_cause + (
            f"\n\nSuggested remediation: {suggestion}" if suggestion else ""
        )
        samples.append(
            {
                "sample_id": f"{scenario_id}/{arm}/r{round_number}",
                "scenario_id": scenario_id,
                "sample_group": sample_group,
                "fault_class": scenario["class"],
                "arm": arm,
                "aggregation": row["aggregation"],
                "round": round_number,
                "incident_id": incident["incident_id"],
                "rag_enabled": bool(row["rag"]),
                "alertname": alertname,
                "user_input": user_input,
                "response": response,
                "reference": scenario["expected_root_cause"],
                "retrieved_contexts": contexts,
                "context_meta": context_meta,
                "cited_runbook_refs": cited_refs,
                "resolved_section_paths": resolved_paths,
                "resolved_citations": resolved_records,
                "search_queries": [
                    {
                        "query": tool["args"].get("query"),
                        "top_k": tool["args"].get("top_k"),
                    }
                    for tool in incident["tool_log"]
                    if tool.get("tool") == "search_runbook" and tool.get("ok")
                ],
                "citation_hit": scenario["expected_runbook"] in cited_refs
                or any(ref.startswith(scenario["expected_runbook"] + "#") for ref in cited_refs),
                "root_cause": root_cause,
                "suggestion": suggestion,
                "evidence_items": len(evidence),
                "task_index": {
                    "file": "eval/results/agent_runs.jsonl",
                    "index": rows.index(row),
                },
            }
        )
    return {
        "version": RUN_VERSION,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "source": "E2-final (eval/results/agent_runs.jsonl), RAG-on arms only",
        "n_samples": len(samples),
        "sample_design": {
            "baseline_n12": "original 2026-12-19 selection (first 12 samples)",
            "expansion_n12": "2026-12-20 expansion (next 12 samples)",
            "arms": "12 agg_on_rag_on + 12 agg_off_rag_on",
            "rounds": "8 x round 1, 8 x round 2, 8 x round 3",
            "scenarios": "all 16 E2 scenarios",
        },
        "selection_rule": (
            "24 RAG-on E2 answers: the original 12 baseline samples (all 8 fault "
            "classes; both aggregation-on and aggregation-off RAG-on arms; rounds "
            "1-2; incidents[0] for aggregation-off tasks, the harness-scored "
            "incident) plus 12 expansion samples (the opposite aggregation arm "
            "at round 3 for 8 baseline scenarios, and the 4 scenarios not in the "
            "baseline: imagepull-02, pvc-02, ttft-01, http5xx-01). Combined: all "
            "16 scenarios, 12 samples per arm, 8 samples per round, fixed by "
            "design rather than filtered on citation hit."
        ),
        "contexts_definition": (
            "Contexts are a reconstruction of what the agent cited: each cited "
            "corpus section (full Markdown section text, all chunks) plus each "
            "observed evidence item (Kubernetes/Prometheus/tool observation), in "
            "evidence order. They are not the raw top-k retrieval payloads (those "
            "were not persisted in the E2 artifacts); the exact search_runbook "
            "queries are recorded per sample."
        ),
        "samples": samples,
    }


def _print_summary(queries: dict[str, Any], samples: dict[str, Any]) -> None:
    subsets: dict[str, int] = defaultdict(int)
    for entry in queries["queries"]:
        subsets[entry["subset"]] += 1
    print(f"queries: {len(queries['queries'])} {dict(subsets)}")
    print(f"samples: {len(samples['samples'])}")
    for sample in samples["samples"]:
        runbook_contexts = sum(
            1 for meta in sample["context_meta"] if meta["kind"] == "cited_section"
        )
        evidence_contexts = sum(
            1 for meta in sample["context_meta"] if meta["kind"] == "observed_evidence"
        )
        print(
            f"  {sample['sample_id']}: contexts={len(sample['retrieved_contexts'])} "
            f"(sections={runbook_contexts}, evidence={evidence_contexts}) "
            f"citation_hit={sample['citation_hit']}"
        )


def main() -> None:
    chunks = build_chunks(find_repo_root())
    by_source: dict[str, list[Any]] = defaultdict(list)
    for chunk in chunks:
        by_source[chunk.source].append(chunk)
    chunks_by_source = dict(by_source)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    queries = build_query_set(chunks_by_source)
    samples = build_samples(chunks_by_source)
    (OUT_DIR / "queries_topk.json").write_text(
        json.dumps(queries, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (OUT_DIR / "samples.json").write_text(
        json.dumps(samples, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    _print_summary(queries, samples)
    print(f"wrote {OUT_DIR / 'queries_topk.json'}")
    print(f"wrote {OUT_DIR / 'samples.json'}")


if __name__ == "__main__":
    main()
