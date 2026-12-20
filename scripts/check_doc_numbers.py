#!/usr/bin/env python3
"""Lightweight documentation consistency check for the P0/P1 close-out.

The project has many evidence files; this script guards the small set of
"headline" numbers that must agree across the front-page docs, and verifies that
key evidence snapshots exist. It is intentionally a smoke check, not a full
prose linter: historical snapshots (e.g. the 214-chunk parity run, the n=12
RAGAS baseline) are allowed when the line says so.

Run:
    .venv\\Scripts\\python scripts\\check_doc_numbers.py
    .venv\\Scripts\\python scripts\\check_doc_numbers.py --json
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

# Current headline facts (2026-12-20). Update these when the evidence changes.
CURRENT = {
    "live_rag_chunks": "291",
    "ragas_n": "n=24",
    "ragas_faithfulness": "0.8237",
    "ragas_recall": "0.8333",
    "security_cases": "38/38",
    "live_index_note": "291 chunks / 22 sources",
}

# Phrases that must not appear in the three current-facing docs.
STALE_PHRASES = {
    "README.md": [
        "214-chunk corpus",
        "121 chunks",
        "12/96",
        "no commits or pushes",
        "No commits or pushes",
    ],
    "docs/architecture.md": [
        "214-chunk corpus",
        "121 chunks",
        "12/96",
        "no commits or pushes",
        "No commits or pushes",
    ],
    "docs/resume.md": [
        "214-chunk corpus",
        "121 chunks",
        "12/96",
        "12/96 个",
        "no commits or pushes",
        "No commits or pushes",
    ],
}

# Old RAGAS values are allowed only on lines explicitly labelled as n=12/baseline.
OLD_RAGAS = ["0.8337", "0.9167"]

REQUIRED_FILES = [
    "eval/results/remediation-2026-12-19/README.md",
    "eval/results/remediation-2026-12-19/real-agent-approve-final.json",
    "eval/results/remediation-2026-12-19/final-metrics.txt",
    "eval/results/remediation-2026-12-19/rbac-can-i.txt",
    "docs/images/remediation-approval-ui.png",
    "eval/results/storm-20261220T085316Z.json",
    "eval/results/storm-20261220T084938Z.json",
    "eval/results/security-summary.json",
    "eval/results/ragas-2026-12-20/summary.md",
    "eval/results/mcp-smoke-20261220T090648Z.json",
    "eval/results/mcp-diagnose-20261220T090800Z.json",
    "eval/results/cloud-task15-followups.json",
    "eval/results/p2-smoke-2026-12-20/summary.json",
    "docs/eval-results-p2.md",
    "infra/terraform/aws/.terraform.lock.hcl",
    "docs/cloud.md",
    "docs/mcp-hardening.md",
    "docs/security.md",
    "docs/p0-p1-plan.md",
]

REQUIRED_TEXT = {
    "README.md": ["291", "n=24", "0.8237", "0.8333", "remediation", "eval-results-p2"],
    "docs/architecture.md": ["291", "n=24", "0.8237", "0.8333"],
    "docs/resume.md": ["291", "n=24", "0.8237", "0.8333"],
    "docs/correlation.md": ["084938", "20261220T085316Z"],
    "docs/security.md": ["38/38", "2026-12-19.2"],
    "docs/mcp-hardening.md": ["401", "20 runbook", "traceparent"],
    "docs/cloud.md": ["not run", "static"],
}


def check() -> dict:
    problems: list[str] = []
    checked: list[str] = []

    for rel, phrases in STALE_PHRASES.items():
        path = ROOT / rel
        checked.append(rel)
        if not path.exists():
            problems.append(f"{rel}: missing")
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            for phrase in phrases:
                if phrase in line:
                    problems.append(f"{rel}:{number}: stale phrase {phrase!r}")
            for value in OLD_RAGAS:
                if value in line and not any(tag in line.lower() for tag in ("n=12", "baseline", "historical", "snapshot")):
                    problems.append(f"{rel}:{number}: old RAGAS value {value!r} without n=12/baseline label")

    for rel in REQUIRED_FILES:
        checked.append(rel)
        if not (ROOT / rel).exists():
            problems.append(f"{rel}: required evidence file missing")

    for rel, tokens in REQUIRED_TEXT.items():
        path = ROOT / rel
        checked.append(rel)
        if not path.exists():
            problems.append(f"{rel}: missing")
            continue
        text = path.read_text(encoding="utf-8")
        for token in tokens:
            if token not in text:
                problems.append(f"{rel}: missing expected token {token!r}")

    # Headline docs must agree on the live RAG chunk count.
    live = CURRENT["live_rag_chunks"]
    for rel in ("README.md", "docs/architecture.md", "docs/resume.md"):
        path = ROOT / rel
        if path.exists() and live not in path.read_text(encoding="utf-8"):
            problems.append(f"{rel}: does not mention current live chunk count {live}")

    return {"ok": not problems, "checked": len(checked), "problems": problems}


def main() -> int:
    parser = argparse.ArgumentParser(description="Check headline doc numbers / evidence presence")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    result = check()
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif result["ok"]:
        print(f"ok: {result['checked']} doc/evidence checks passed")
    else:
        print(f"doc check failed ({len(result['problems'])} problems):", file=sys.stderr)
        for problem in result["problems"]:
            print(f"  - {problem}", file=sys.stderr)
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
