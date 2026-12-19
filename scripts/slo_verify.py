#!/usr/bin/env python3
"""Verify the SLO rule groups in Prometheus and print the current SLI/burn values.

Checks:
  * PrometheusRule ``monitoring/slo-rules`` is loaded: group ``edap-slo-recording``
    has 66 recording rules and group ``edap-slo`` has the 12 expected burn alerts;
    every rule reports ``health=ok`` with no ``lastError``.
  * Every recorded series exists and is readable; prints the 5m/30m/1h/6h/7d
    ratio, the 5m/30m/1h/6h/7d burn rate and the 7d error-budget remaining per
    SLO, and flags whether the 7d SLI is within its target.
  * Lists any firing/pending SLO alerts.

No proxies (NO_PROXY=127.0.0.1,localhost; urllib bypasses proxies for localhost).

Usage:
    python scripts/slo_verify.py
    python scripts/slo_verify.py --out eval/results/slo-rules-verify.json
"""
from __future__ import annotations

import argparse
import json
import math
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from slo_build_rules import BURN_FAST, BURN_SLOW, SLOS, WINDOWS, WINDOW_LABEL  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
PROM = "http://127.0.0.1:19090"
RECORD_COUNT = len(SLOS) * 11
ALERT_COUNT = len(SLOS) * 2


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def get_json(path: str) -> dict:
    with urllib.request.urlopen(PROM + path, timeout=60) as resp:
        return json.load(resp)


def parse_value(raw: str):
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return raw
    if math.isnan(value) or math.isinf(value):
        return None
    return round(value, 6)


def query(expr: str):
    url = PROM + "/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    try:
        with urllib.request.urlopen(url, timeout=60) as resp:
            data = json.load(resp)
    except Exception as exc:  # noqa: BLE001
        return {"error": str(exc)[:240]}
    if data.get("status") != "success":
        return {"error": data.get("error", "query failed")}
    result = data.get("data", {}).get("result", [])
    if not result:
        return {"value": None, "metric": {}}
    return {"value": parse_value(result[0]["value"][1]), "metric": result[0]["metric"]}


def rules_by_group():
    data = get_json("/api/v1/rules")
    groups = {}
    for g in data.get("data", {}).get("groups", []):
        if g.get("name") in ("edap-slo", "edap-slo-recording"):
            groups[g["name"]] = g
    return groups


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify SLO rules and print current SLI/burn values.")
    parser.add_argument("--out", default=None, help="write the JSON evidence to this path")
    parser.add_argument("--quiet", action="store_true", help="only print the summary")
    args = parser.parse_args(argv)

    groups = rules_by_group()
    rec = groups.get("edap-slo-recording")
    alr = groups.get("edap-slo")
    problems: list[str] = []

    def rule_summary(group):
        rules = group.get("rules", []) if group else []
        return {
            "loaded": bool(group),
            "file": (group or {}).get("file"),
            "interval": (group or {}).get("interval"),
            "count": len(rules),
            "bad_health": [r["name"] for r in rules if r.get("health") != "ok"],
            "last_errors": {r["name"]: r.get("lastError") for r in rules if r.get("lastError")},
            "states": {r["name"]: r.get("state") for r in rules if r.get("state")},
        }

    rec_summary = rule_summary(rec)
    alr_summary = rule_summary(alr)
    if rec_summary["count"] != RECORD_COUNT:
        problems.append(f"edap-slo-recording has {rec_summary['count']} rules, expected {RECORD_COUNT}")
    if alr_summary["count"] != ALERT_COUNT:
        problems.append(f"edap-slo has {alr_summary['count']} rules, expected {ALERT_COUNT}")
    if rec_summary["bad_health"]:
        problems.append(f"edap-slo-recording unhealthy rules: {rec_summary['bad_health']}")
    if alr_summary["bad_health"]:
        problems.append(f"edap-slo unhealthy rules: {alr_summary['bad_health']}")

    expected_alerts = []
    for slo in SLOS:
        pascal = "".join(part.capitalize() for part in slo["id"].split("-"))
        expected_alerts += [f"SLO{pascal}FastBurn", f"SLO{pascal}SlowBurn"]
    present_alerts = [r["name"] for r in (alr or {}).get("rules", [])]
    missing_alerts = [n for n in expected_alerts if n not in present_alerts]
    if missing_alerts:
        problems.append(f"missing SLO alerts: {missing_alerts}")

    # Current values for every recording rule + the 7d target check.
    rows = []
    for slo in SLOS:
        rec_id = slo["record"]
        row = {
            "n": slo["n"],
            "id": slo["id"],
            "title": slo["title"],
            "target": slo["target"],
            "target_pct": round(slo["target"] * 100, 3),
            "window": WINDOW_LABEL,
            "component": slo["component"],
            "sli": slo["sli"],
            "ratios": {},
            "burn": {},
        }
        for win, _step in WINDOWS:
            row["ratios"][win] = query(f"edap:slo_{rec_id}:ratio_{win}").get("value")
            row["burn"][win] = query(f"edap:slo_{rec_id}:burn_{win}").get("value")
        row["error_budget_remaining"] = query(f"edap:slo_{rec_id}:error_budget_remaining").get("value")
        r7 = row["ratios"].get(WINDOW_LABEL)
        if r7 is None:
            row["status"] = "no-data"
        elif r7 >= slo["target"]:
            row["status"] = "within-budget"
        else:
            row["status"] = "over-budget"
        rows.append(row)

    firing = get_json("/api/v1/alerts").get("data", {}).get("alerts", [])
    slo_alerts = [
        {
            "alertname": a["labels"].get("alertname"),
            "state": a.get("state"),
            "activeAt": a.get("activeAt"),
            "value": a.get("value"),
            "slo_id": a["labels"].get("slo_id"),
            "slo_burn": a["labels"].get("slo_burn"),
        }
        for a in firing
        if a["labels"].get("slo") == "true" or str(a["labels"].get("alertname", "")).startswith("SLO")
    ]

    evidence = {
        "generated_at": utc_now(),
        "prometheus": PROM,
        "py_rule_groups": {
            "edap-slo-recording": rec_summary,
            "edap-slo": alr_summary,
        },
        "expected_alert_names": expected_alerts,
        "missing_alert_names": missing_alerts,
        "slo": rows,
        "firing_slo_alerts": slo_alerts,
        "problems": problems,
        "ok": not problems,
    }

    if not args.quiet:
        print(f"SLO rule verification @ {evidence['generated_at']}  ({PROM})")
        print(f"  edap-slo-recording: loaded={rec_summary['loaded']} count={rec_summary['count']}/{RECORD_COUNT} "
              f"bad_health={rec_summary['bad_health']} last_errors={rec_summary['last_errors']}")
        print(f"  edap-slo          : loaded={alr_summary['loaded']} count={alr_summary['count']}/{ALERT_COUNT} "
              f"bad_health={alr_summary['bad_health']} last_errors={alr_summary['last_errors']}")
        print()
        print(f"{'SLO':<38} {'tgt':>6} {'5m':>8} {'30m':>8} {'1h':>8} {'6h':>8} {'7d':>8} {'burn7d':>8} {'budget':>8}  status")
        for row in rows:
            def pct(v):
                return "n/a" if v is None else f"{v * 100:.3f}%"
            def num(v):
                return "n/a" if v is None else f"{v:.2f}"
            print(
                f"{row['id']:<38} {row['target_pct']:>5.1f}% {pct(row['ratios'].get('5m')):>8} "
                f"{pct(row['ratios'].get('30m')):>8} {pct(row['ratios'].get('1h')):>8} "
                f"{pct(row['ratios'].get('6h')):>8} {pct(row['ratios'].get('7d')):>8} "
                f"{num(row['burn'].get('7d')):>8} {num(row['error_budget_remaining']):>8}  {row['status']}"
            )
        print()
        print(f"  burn thresholds: fast >{BURN_FAST:g}x (1h+5m, for 2m, critical); slow >{BURN_SLOW:g}x (6h+30m, for 15m, warning)")
        print(f"  firing/pending SLO alerts: {json.dumps(slo_alerts) if slo_alerts else '[]'}")
        print(f"  problems: {problems if problems else 'none'}")

    if args.out:
        out = Path(args.out)
        if not out.is_absolute():
            out = REPO_ROOT / out
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        print(f"  wrote {out}")
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(main())
