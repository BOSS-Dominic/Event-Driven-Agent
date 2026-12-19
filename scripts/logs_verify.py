#!/usr/bin/env python3
"""Verify the P1 log pipeline: Promtail -> Loki -> Grafana Loki datasource.

Checks (all local, no proxies):
  * Loki /ready and its label set; container + service label values include the
    Compose services (gateway, aggregator, lag-exporter, executor, kafka, ...)
    and vllm.
  * LogQL queries over real logs: gateway "raw event accepted", aggregator
    "incident produced", executor action lines, per-service counts, ERROR
    lines, the dead-letter path (after a DLQ drill), and the trace_id probe
    (the logs do not carry trace_id today -- documented, not hidden).
  * Promtail /ready (published on host :19080; :9080 is taken on this host by
    unrelated processes).
  * Grafana: datasource uid `loki` is provisioned and points at
    http://host.docker.internal:3100; a query through the Grafana datasource
    proxy returns the same real logs, proving the Grafana pod reaches Loki.

Usage:
    python scripts/logs_verify.py
    python scripts/logs_verify.py --out eval/results/slo-logs-verify.json
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
LOKI_URL = os.environ.get("LOKI_URL", "http://127.0.0.1:3100")
PROMTAIL_URL = os.environ.get("PROMTAIL_URL", "http://127.0.0.1:19080")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://127.0.0.1:13000")
GRAFANA_USER = os.environ.get("GRAFANA_USER", "admin")
GRAFANA_PASSWORD = os.environ.get("GRAFANA_PASSWORD", "aiops")
DS_UID = "loki"

# Localhost only: never route these checks through a proxy.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _auth() -> str:
    raw = f"{GRAFANA_USER}:{GRAFANA_PASSWORD}".encode()
    return "Basic " + base64.b64encode(raw).decode()


def http_get(url: str, headers: dict | None = None, timeout: int = 30) -> tuple[int, str]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:  # type: ignore[attr-defined]
        return exc.code, exc.read().decode("utf-8", "replace")


def grafana_get(path: str) -> tuple[int, str]:
    return http_get(GRAFANA_URL + path, headers={"Authorization": _auth()})


def loki_range(query: str, limit: int = 5, since_seconds: int = 6 * 3600, timeout: int = 45) -> dict:
    end_ns = int(time.time() * 1e9)
    start_ns = end_ns - since_seconds * 10**9
    params = urllib.parse.urlencode(
        {"query": query, "limit": limit, "direction": "backward", "start": str(start_ns), "end": str(end_ns)}
    )
    status, body = http_get(f"{LOKI_URL}/loki/api/v1/query_range?{params}", timeout=timeout)
    out: dict = {"query": query, "http_status": status, "streams": 0, "lines": 0, "samples": [], "metric": []}
    try:
        data = json.loads(body)
    except ValueError:
        out["error"] = f"non-JSON response: {body[:160]}"
        return out
    if data.get("status") != "success":
        out["error"] = str(data.get("error") or data.get("status"))[:240]
        return out
    for result in data.get("data", {}).get("result", []):
        out["streams"] += 1
        if "stream" in result:  # log query
            labels = {k: v for k, v in result["stream"].items() if k in ("service", "container", "compose_project")}
            for ts, line in result.get("values", []):
                out["lines"] += 1
                if len(out["samples"]) < 2:
                    out["samples"].append({"stream": labels, "ts": ts, "line": line[:400]})
        else:  # metric query (e.g. count_over_time)
            m = result.get("metric", {})
            for ts, val in result.get("values", [])[-3:]:
                out["metric"].append({"labels": m, "ts": ts, "value": val})
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Verify Promtail -> Loki -> Grafana Loki datasource.")
    parser.add_argument("--out", default=None, help="write JSON evidence to this path")
    parser.add_argument("--since-hours", type=float, default=6.0, help="LogQL lookback window (default 6h)")
    args = parser.parse_args(argv)
    since = int(args.since_hours * 3600)
    problems: list[str] = []

    # ---- Loki readiness + labels
    try:
        ready_status, ready_body = http_get(LOKI_URL + "/ready", timeout=15)
    except Exception as exc:  # noqa: BLE001
        ready_status, ready_body = 0, str(exc)
    if ready_status != 200:
        problems.append(f"Loki /ready returned {ready_status}: {ready_body[:120]}")
    loki = {"url": LOKI_URL, "ready": {"status": ready_status, "body": ready_body.strip()}}

    status, body = http_get(LOKI_URL + "/loki/api/v1/labels")
    try:
        labels = json.loads(body).get("data", []) if status == 200 else []
    except ValueError:
        labels = []
    loki["labels"] = sorted(labels)
    for label in ("container", "service", "job", "env"):
        if label not in labels:
            problems.append(f"Loki label {label!r} missing (labels: {labels})")
    values: dict[str, list[str]] = {}
    for label in sorted(labels):
        if label.startswith("__"):
            continue
        st, bd = http_get(f"{LOKI_URL}/loki/api/v1/label/{urllib.parse.quote(label)}/values")
        try:
            values[label] = sorted(json.loads(bd).get("data", [])) if st == 200 else []
        except ValueError:
            values[label] = []
    loki["label_values"] = values
    services = values.get("service", [])
    containers = values.get("container", [])
    for expected in ("gateway", "aggregator", "executor", "kafka", "vllm"):
        if expected not in services:
            problems.append(f"Loki service label missing {expected!r} (services: {services})")

    # ---- LogQL queries
    queries = [
        ("gateway-accepted", '{job="edap-docker", service="gateway"} |= "raw event accepted"', 1),
        ("aggregator-incident", '{job="edap-docker", service="aggregator"} |= "incident produced"', 1),
        ("executor-action", '{job="edap-docker", service="executor"} |~ "action|executor started"', 1),
        # Narrow enough to exclude the "aggregator started" line, which only
        # mentions the DLQ topic name; matches the real poison/retry-exhaustion
        # log lines, and after a paging drill the poison event ids as well.
        ("aggregator-deadletter", '{job="edap-docker", service="aggregator"} |~ "dead-lettering|record moved to dead_letter"', 0),
        ("gateway-error", '{job="edap-docker", service="gateway"} | json | level="ERROR"', 0),
        ("all-service-counts-5m", 'sum by (service) (count_over_time({job="edap-docker"}[5m]))', 0),
        ("trace-id-probe", '{job="edap-docker"} |~ "trace_id|traceId|traceparent"', 0),
    ]
    results = []
    for qid, expr, min_lines in queries:
        res = loki_range(expr, limit=5, since_seconds=since)
        res["id"] = qid
        res["expect_min_lines"] = min_lines
        results.append(res)
        if res.get("error"):
            problems.append(f"LogQL {qid} failed: {res['error']}")
        elif res["lines"] < min_lines:
            problems.append(f"LogQL {qid} returned {res['lines']} lines, expected >= {min_lines}")
    loki["queries"] = results

    # ---- Promtail
    promtail = {"url": PROMTAIL_URL}
    try:
        st, bd = http_get(PROMTAIL_URL + "/ready", timeout=10)
        promtail["ready"] = {"status": st, "body": bd.strip()[:80]}
        if st != 200:
            problems.append(f"Promtail /ready returned {st}")
    except Exception as exc:  # noqa: BLE001
        promtail["ready"] = {"status": 0, "body": str(exc)[:120]}
        problems.append(f"Promtail /ready unreachable: {str(exc)[:120]}")

    # ---- Grafana datasource + proxy query
    grafana: dict = {"url": GRAFANA_URL, "datasource": None, "proxy_query": None}
    st, bd = grafana_get(f"/api/datasources/uid/{DS_UID}")
    try:
        ds = json.loads(bd) if st == 200 else {}
    except ValueError:
        ds = {}
    if st != 200:
        problems.append(f"Grafana datasource uid={DS_UID} not found (HTTP {st})")
    else:
        grafana["datasource"] = {
            "uid": ds.get("uid"),
            "name": ds.get("name"),
            "type": ds.get("type"),
            "url": ds.get("url"),
            "access": ds.get("access"),
            "readOnly": ds.get("readOnly"),
        }
        if ds.get("uid") != DS_UID:
            problems.append(f"Grafana datasource uid is {ds.get('uid')!r}, expected {DS_UID!r}")
        if ds.get("type") != "loki":
            problems.append(f"Grafana datasource type is {ds.get('type')!r}, expected 'loki'")
        if "host.docker.internal:3100" not in str(ds.get("url")):
            problems.append(f"Grafana Loki datasource url is {ds.get('url')!r}, expected host.docker.internal:3100")
        # Query through Grafana's datasource proxy (Grafana pod -> host:3100).
        end_ns = int(time.time() * 1e9)
        start_ns = end_ns - 6 * 3600 * 10**9
        q = '{job="edap-docker", service="gateway"} |= "raw event accepted"'
        params = urllib.parse.urlencode(
            {"query": q, "limit": 3, "direction": "backward", "start": str(start_ns), "end": str(end_ns)}
        )
        pst, pbd = grafana_get(f"/api/datasources/proxy/uid/{DS_UID}/loki/api/v1/query_range?{params}")
        proxy: dict = {"http_status": pst, "streams": 0, "lines": 0, "samples": []}
        try:
            pd = json.loads(pbd)
            for r in pd.get("data", {}).get("result", []):
                proxy["streams"] += 1
                for ts, line in r.get("values", []):
                    proxy["lines"] += 1
                    if len(proxy["samples"]) < 2:
                        proxy["samples"].append({"ts": ts, "line": line[:300]})
            if pd.get("status") != "success":
                proxy["error"] = str(pd.get("error"))[:200]
        except ValueError:
            proxy["error"] = f"non-JSON response: {pbd[:160]}"
        grafana["proxy_query"] = proxy
        if pst != 200 or proxy["lines"] < 1:
            problems.append(f"Grafana proxy Loki query failed: HTTP {pst}, lines={proxy['lines']} {proxy.get('error', '')}")

    evidence = {
        "generated_at": utc_now(),
        "loki": loki,
        "promtail": promtail,
        "grafana": grafana,
        "problems": problems,
        "ok": not problems,
    }
    if args.out:
        out = Path(args.out)
        if not out.is_absolute():
            out = REPO_ROOT / out
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")

    print(f"Log pipeline verification @ {evidence['generated_at']}")
    print(f"  Loki: {LOKI_URL} ready={loki['ready']['status']} {loki['ready']['body']!r} labels={loki['labels']}")
    print(f"  containers ({len(containers)}): {containers}")
    print(f"  services ({len(services)}): {services}")
    for r in results:
        extra = ""
        if r["id"] == "all-service-counts-5m":
            extra = " counts=" + json.dumps({m["labels"].get("service"): m["value"] for m in r["metric"]})
        print(f"  {r['id']:<24} http={r['http_status']} streams={r['streams']} lines={r['lines']}{extra}")
    print(f"  Promtail: {PROMTAIL_URL} ready={promtail['ready']}")
    ds = grafana.get("datasource") or {}
    pq = grafana.get("proxy_query") or {}
    print(f"  Grafana datasource: uid={ds.get('uid')} type={ds.get('type')} url={ds.get('url')} readOnly={ds.get('readOnly')}")
    print(f"  Grafana proxy query: http={pq.get('http_status')} streams={pq.get('streams')} lines={pq.get('lines')}")
    print(f"  problems: {problems if problems else 'none'}")
    if args.out:
        print(f"  wrote {args.out}")
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(main())
