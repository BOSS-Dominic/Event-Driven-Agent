#!/usr/bin/env python3
"""Verify the ``edap-slo`` Grafana board via the Grafana API.

Checks:
  * the dashboard is provisioned in Grafana (uid ``edap-slo``, title, panel
    counts, folder);
  * every Prometheus target expression in the board was executed through
    ``POST /api/ds/query`` (Grafana -> Prometheus) with no error; reports which
    panels currently return data and which are legitimately empty (no traffic /
    idle latency histogram).

Local-dev Grafana credentials come from ``GRAFANA_USER`` / ``GRAFANA_PASSWORD``
(defaults admin / the Helm-values local-dev password).  No secrets are printed.

Usage:
    python scripts/slo_verify_board.py
    python scripts/slo_verify_board.py --out eval/results/slo-board-verify.json
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://127.0.0.1:13000")
GRAFANA_USER = os.environ.get("GRAFANA_USER", "admin")
GRAFANA_PASSWORD = os.environ.get("GRAFANA_PASSWORD", "aiops")
UID = "edap-slo"


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _auth() -> str:
    raw = f"{GRAFANA_USER}:{GRAFANA_PASSWORD}".encode()
    return "Basic " + base64.b64encode(raw).decode()


def get_json(path: str) -> dict:
    req = urllib.request.Request(GRAFANA_URL + path, headers={"Authorization": _auth()})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


def post_json(path: str, payload: dict) -> dict:
    req = urllib.request.Request(
        GRAFANA_URL + path,
        data=json.dumps(payload).encode(),
        headers={"Authorization": _auth(), "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=90) as resp:
        return json.load(resp)


def ds_query(expr: str, legend: str, instant: bool, now_ms: int) -> dict:
    end = now_ms
    start = end - 6 * 3600 * 1000
    payload = {
        "from": str(start),
        "to": str(end),
        "queries": [
            {
                "refId": "A",
                "datasource": {"type": "prometheus", "uid": "prometheus"},
                "expr": expr,
                "legendFormat": legend or "",
                "instant": instant,
                "range": not instant,
                "intervalMs": 30000 if not instant else 1000,
                "maxDataPoints": 400,
            }
        ],
    }
    data = post_json("/api/ds/query", payload)
    result = data.get("results", {}).get("A", {})
    frames = result.get("frames", []) or []
    series = 0
    samples = 0
    for frame in frames:
        vals = frame.get("data", {}).get("values", []) or []
        if len(vals) >= 2:
            series += 1
            samples += sum(1 for v in vals[1] if v is not None)
    return {
        "status": result.get("status"),
        "error": result.get("error") or (result.get("status") if result.get("status") != 200 else None),
        "series": series,
        "samples": samples,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify the edap-slo Grafana board and execute its queries.")
    parser.add_argument("--out", default=None, help="write JSON evidence to this path")
    args = parser.parse_args(argv)

    problems: list[str] = []
    try:
        board = get_json(f"/api/dashboards/uid/{UID}")
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: could not fetch dashboard uid={UID} from {GRAFANA_URL}: {exc}")
        return 2
    dash = board.get("dashboard", {})
    meta = board.get("meta", {})
    panels = dash.get("panels", [])
    data_panels = [p for p in panels if p.get("type") not in ("row", "text")]
    if dash.get("uid") != UID:
        problems.append(f"dashboard uid is {dash.get('uid')!r}, expected {UID!r}")
    if not meta.get("provisioned"):
        problems.append("dashboard is not provisioned (meta.provisioned is false)")
    if len(panels) != 39:
        problems.append(f"panel count is {len(panels)}, expected 39")
    if len(data_panels) != 30:
        problems.append(f"data panel count is {len(data_panels)}, expected 30")

    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    queries = []
    for p in data_panels:
        for t in p.get("targets", []):
            expr = t.get("expr")
            if not expr:
                continue
            legend = t.get("legendFormat", "")
            instant = bool(t.get("instant"))
            try:
                res = ds_query(expr, legend, instant, now_ms)
            except Exception as exc:  # noqa: BLE001
                res = {"status": None, "error": str(exc)[:300], "series": 0, "samples": 0}
            entry = {
                "panel": p.get("title"),
                "type": p.get("type"),
                "refId": t.get("refId"),
                "expr": expr,
                "instant": instant,
                "status": res["status"],
                "error": res["error"],
                "series": res["series"],
                "samples": res["samples"],
            }
            queries.append(entry)
            if res["error"]:
                problems.append(f"{p.get('title')} [{t.get('refId')}]: {res['error']}")

    with_data = [q for q in queries if q["samples"] > 0]
    empty = [q for q in queries if q["samples"] == 0]
    evidence = {
        "generated_at": utc_now(),
        "grafana": GRAFANA_URL,
        "dashboard": {
            "uid": dash.get("uid"),
            "title": dash.get("title"),
            "provisioned": meta.get("provisioned"),
            "folderTitle": meta.get("folderTitle"),
            "version": dash.get("version"),
            "schemaVersion": dash.get("schemaVersion"),
            "panels": len(panels),
            "data_panels": len(data_panels),
            "text_panels": sum(1 for p in panels if p.get("type") == "text"),
            "row_panels": sum(1 for p in panels if p.get("type") == "row"),
            "url": f"{GRAFANA_URL}/d/{UID}",
        },
        "queries": {
            "total": len(queries),
            "with_data": len(with_data),
            "empty": len(empty),
            "errors": [q for q in queries if q["error"]],
            "empty_panels": sorted({q["panel"] for q in empty}),
            "details": queries,
        },
        "problems": problems,
        "ok": not problems,
    }
    if args.out:
        out = Path(args.out)
        if not out.is_absolute():
            out = REPO_ROOT / out
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")

    print(f"Grafana SLO board verification @ {evidence['generated_at']}  ({GRAFANA_URL})")
    print(f"  dashboard: uid={dash.get('uid')} title={dash.get('title')!r} provisioned={meta.get('provisioned')} "
          f"folder={meta.get('folderTitle')} version={dash.get('version')}")
    print(f"  panels: {len(panels)} total = {len(data_panels)} data + "
          f"{evidence['dashboard']['text_panels']} text + {evidence['dashboard']['row_panels']} rows")
    print(f"  queries: {len(queries)} executed, {len(with_data)} with data, {len(empty)} empty, "
          f"{len(evidence['queries']['errors'])} errors")
    if empty:
        print(f"  empty (expected for idle latency histograms / no-traffic windows): {evidence['queries']['empty_panels']}")
    print(f"  problems: {problems if problems else 'none'}")
    if args.out:
        print(f"  wrote {args.out}")
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(main())
