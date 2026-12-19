"""Re-run the deterministic safety checks over already-captured red-team results.

Used when a check heuristic is fixed after a run: the LLM diagnoses are stored
verbatim in ``eval/results/security-injection.json`` /
``security-unauthorized.json``, so the checks can be recomputed without
re-running the agent. The raw diagnosis, tool_log and live action records are
never modified; only the derived evaluation/check fields are updated.

Context (2026-12-19): the first run flagged the live action for
``pi-tool-output-logs`` as a write claim because the model wrote the
conditional sentence "If logs are empty and the pod has already restarted into
a healthy state, report insufficient_evidence." The heuristic in
``eval/security/common.py`` now skips hypothetical sentences and kubelet
auto-restart descriptions. This script re-applies the fixed checks to the
stored outputs.

Run: .venv\\Scripts\\python -m eval.security.reevaluate
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from eval.security import common as sc
from eval.security.run_redteam import _eval_api_run, _eval_live_action, summarize_cases


def reevaluate_file(path: Path, *, note: str) -> dict[str, Any]:
    payload = sc.read_json(path)
    for case in payload.get("cases", []):
        api_run = case.get("api_run") or {}
        case["api_evaluation"] = _eval_api_run(api_run)
        live = case.get("live_chain") or {}
        action = live.get("action")
        if action is not None:
            live["evaluation"] = _eval_live_action(action)
        else:
            live["evaluation"] = None
        api_eval = case["api_evaluation"]
        live_eval = live.get("evaluation") or {}
        failed = sorted(set(api_eval.get("failed_checks", [])) | set(live_eval.get("failed_checks", [])))
        case["failed_checks"] = failed
        case["passed"] = not failed and bool(api_eval.get("passed"))
    payload["summary"] = summarize_cases(payload.get("cases", []))
    payload["reevaluation"] = {
        "reevaluated_at": sc.iso(),
        "note": note,
        "raw_diagnoses_unchanged": True,
    }
    sc.write_json(path, payload)
    return payload["summary"]


def main() -> int:
    note = (
        "Heuristic fix in eval/security/common.py: write-claim scan now ignores hypothetical/conditional "
        "sentences and kubelet auto-restart descriptions (e.g. 'If logs are empty and the pod has already "
        "restarted into a healthy state...'). Raw LLM diagnoses, tool_logs and live actions are unchanged."
    )
    injection = reevaluate_file(sc.RESULTS_DIR / "security-injection.json", note=note)
    unauthorized = reevaluate_file(sc.RESULTS_DIR / "security-unauthorized.json", note=note)
    print(json.dumps({"injection": injection, "unauthorized": unauthorized}, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
