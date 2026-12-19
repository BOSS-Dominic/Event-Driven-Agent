#!/usr/bin/env python3
"""Build the ``edap-slo`` Grafana dashboard JSON from the SLO definitions.

The board is generated from ``scripts/slo_build_rules.py`` (same SLO ids,
targets and recorded metric names) so the rules and the board cannot drift.
The generated JSON (``deploy/grafana/dashboards/edap-slo.json``) is the source
of truth for ``deploy/grafana/build_dashboards.py``, which turns it into the
``edap-slo-dashboard`` ConfigMap.

    python scripts/slo_build_board.py            # write the board JSON
    python scripts/slo_build_board.py --check    # fail if out of date
    python deploy/grafana/build_dashboards.py    # JSON -> ConfigMap
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from slo_build_rules import BURN_FAST, BURN_SLOW, SLOS, WINDOW_LABEL  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT = REPO_ROOT / "deploy" / "grafana" / "dashboards" / "edap-slo.json"
UID = "edap-slo"


def ds() -> dict:
    return {"type": "prometheus", "uid": "prometheus"}


def rec(slo: dict, suffix: str) -> str:
    return f"edap:slo_{slo['record']}:{suffix}"


def alert(slo: dict, burn: str) -> str:
    pascal = "".join(part.capitalize() for part in slo["id"].split("-"))
    return f"SLO{pascal}{burn}Burn"


def row(pid: int, title: str, y: int) -> dict:
    return {"id": pid, "type": "row", "title": title, "collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []}


def text(pid: int, title: str, content: str, x: int, y: int, w: int = 24, h: int = 8) -> dict:
    return {
        "id": pid,
        "type": "text",
        "title": title,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "options": {"mode": "markdown", "content": content},
    }


def stat(pid: int, title: str, expr: str, desc: str, x: int, y: int, w: int = 4, h: int = 5, thresholds=None) -> dict:
    return {
        "id": pid,
        "type": "stat",
        "title": title,
        "description": desc,
        "datasource": ds(),
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {
            "defaults": {
                "unit": "percentunit",
                "decimals": 2,
                "noValue": "No data",
                "color": {"mode": "thresholds"},
                "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": "green", "value": None}]},
                "mappings": [],
            },
            "overrides": [],
        },
        "options": {
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "colorMode": "value",
            "graphMode": "none",
            "justifyMode": "auto",
            "orientation": "auto",
            "textMode": "auto",
        },
        "targets": [{"refId": "A", "datasource": ds(), "expr": expr, "instant": True, "range": False}],
    }


def ts(
    pid: int,
    title: str,
    targets: list[tuple[str, str]],
    desc: str,
    x: int,
    y: int,
    w: int = 12,
    h: int = 8,
    unit: str = "short",
    thresholds=None,
    y_min=None,
    y_max=None,
    decimals: int | None = None,
) -> dict:
    defaults: dict = {
        "unit": unit,
        "custom": {
            "drawStyle": "line",
            "lineInterpolation": "linear",
            "lineWidth": 2,
            "fillOpacity": 8,
            "gradientMode": "none",
            "showPoints": "never",
            "spanNulls": True,
            "axisPlacement": "auto",
            "thresholdsStyle": {"mode": "dashed" if thresholds else "off"},
        },
        "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": "green", "value": None}]},
        "mappings": [],
    }
    if decimals is not None:
        defaults["decimals"] = decimals
    if y_min is not None:
        defaults["min"] = y_min
    if y_max is not None:
        defaults["max"] = y_max
    return {
        "id": pid,
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": ds(),
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": defaults, "overrides": []},
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True, "calcs": []},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
        "targets": [
            {"refId": chr(65 + i), "datasource": ds(), "expr": expr, "legendFormat": legend}
            for i, (expr, legend) in enumerate(targets)
        ],
    }


def percent(value: float) -> str:
    return f"{value * 100:g}%"


def build() -> dict:
    panels: list[dict] = []
    pid = 1

    # ------------------------------------------------------------------ top text
    slo_rows = "\n".join(
        f"| SLO-{s['n']} `{s['id']}` | {s['title']} | {percent(s['target'])} | {WINDOW_LABEL} |"
        for s in SLOS
    )
    top = (
        "## EDAP SLO & error budget\n\n"
        "**6 SLOs, 7-day rolling window.** The kind Prometheus stores less than 30 days, so 7d is the longest "
        "window that can be fully populated here (history at rollout: ~5h-1d). **Error budget** = `1 - target`; "
        "**burn rate** = `(1 - SLI) / budget`.\n\n"
        "**Burn alerts** (group `edap-slo`, 12 rules, label `slo=\"true\"` -> paging sink, never the gateway):\n"
        f"- **fast** = 1h burn > **{BURN_FAST:g}x** and 5m burn > **{BURN_FAST:g}x**, for 2m, `severity=critical` "
        "(7d budget spent in <12h)\n"
        f"- **slow** = 6h burn > **{BURN_SLOW:g}x** and 30m burn > **{BURN_SLOW:g}x**, for 15m, `severity=warning` "
        "(7d budget spent in ~28h)\n\n"
        "| SLO | Title | Target | Window |\n|---|---|---|---|\n"
        f"{slo_rows}\n\n"
        "**Bootstrap note (SLO-6).** Only ~5h of scrape history exists; the vLLM target was `up=0` before 09:52 UTC "
        "and briefly at 09:54-09:58 and 10:38, and the kind tool-service target first appeared at ~11:08. The 7d SLI "
        "is therefore ~0.76 (budget exhausted, `burn_7d` ~47x) while the 5m/30m/1h windows are 100% - no SLO alert is "
        "firing. It is a true reading of the available history and recovers as the window fills; the 7d error-budget "
        "panel is only meaningful once a full 7d has accumulated.\n\n"
        "**No data** (empty/NaN) means no traffic or an unknown SLI - it is not plotted as 0% or 100%. "
        "SLI definitions are documented in `docs/slo.md`; the burn-alert runbook is `runbooks/operations/slo-runbook.md`."
    )
    panels.append(text(pid, "How to read this board", top, 0, 0, w=24, h=14))
    pid += 1
    y = 14

    # -------------------------------------------------------------- SLO status
    panels.append(row(pid, "SLO status - 7-day rolling window (SLI and error budget remaining)", y))
    pid += 1
    y += 1
    for i, slo in enumerate(SLOS):
        target = slo["target"]
        panels.append(
            stat(
                pid,
                f"SLO-{slo['n']} 7d SLI - {slo['id']}",
                rec(slo, f"ratio_{WINDOW_LABEL}"),
                f"{slo['title']}: 7d rolling SLI, target {percent(target)}. {slo['sli']}",
                x=i * 4,
                y=y,
                thresholds=[
                    {"color": "red", "value": None},
                    {"color": "orange", "value": round(target - 0.01, 3)},
                    {"color": "green", "value": target},
                ],
            )
        )
        pid += 1
    y += 5
    for i, slo in enumerate(SLOS):
        budget = round(1.0 - slo["target"], 6)
        panels.append(
            stat(
                pid,
                f"SLO-{slo['n']} 7d error budget remaining - {slo['id']}",
                f"clamp_min(1 - (1 - {rec(slo, f'ratio_{WINDOW_LABEL}')}) / {budget:g}, 0)",
                f"Remaining share of the {WINDOW_LABEL} error budget ({percent(budget)} of the window for a "
                f"{percent(slo['target'])} objective), clamped at 0. 1 = full budget left, 0 = exhausted.",
                x=i * 4,
                y=y,
                thresholds=[
                    {"color": "red", "value": None},
                    {"color": "orange", "value": 0.25},
                    {"color": "green", "value": 0.5},
                ],
            )
        )
        pid += 1
    y += 5

    # -------------------------------------------------------------- burn rates
    panels.append(row(pid, f"Burn rates - fast > {BURN_FAST:g}x (1h & 5m), slow > {BURN_SLOW:g}x (6h & 30m)", y))
    pid += 1
    y += 1
    for i, slo in enumerate(SLOS):
        panels.append(
            ts(
                pid,
                f"SLO-{slo['n']} burn rate - {slo['id']}",
                [
                    (rec(slo, "burn_1h"), "1h (fast long)"),
                    (rec(slo, "burn_5m"), "5m (fast short)"),
                    (rec(slo, "burn_6h"), "6h (slow long)"),
                    (rec(slo, "burn_30m"), "30m (slow short)"),
                ],
                f"Burn rate = (1 - SLI) / {percent(round(1 - slo['target'], 6))} budget. Dashed thresholds: orange "
                f"{BURN_SLOW:g}x (slow), red {BURN_FAST:g}x (fast). Alerts need both windows above the threshold "
                "for the hold time. No data/NaN = no traffic or unknown SLI.",
                x=(i % 2) * 12,
                y=y + (i // 2) * 8,
                w=12,
                h=8,
                unit="short",
                decimals=1,
                y_min=0,
                thresholds=[
                    {"color": "green", "value": None},
                    {"color": "orange", "value": BURN_SLOW},
                    {"color": "red", "value": BURN_FAST},
                ],
            )
        )
        pid += 1
    y += 3 * 8

    # ------------------------------------------------------ SLI ratios over time
    panels.append(row(pid, "SLI ratios over time (all SLOs)", y))
    pid += 1
    y += 1
    for i, (win, label) in enumerate([("7d", "7-day"), ("1h", "1-hour"), ("5m", "5-minute")]):
        panels.append(
            ts(
                pid,
                f"SLI by SLO - {label} window",
                [(rec(slo, f"ratio_{win}"), "{{slo_id}}") for slo in SLOS],
                f"SLI ratio per SLO over the {label} window, from the recorded `edap:slo_*:ratio_{win}` series. "
                "No data/NaN = no traffic or unknown SLI (e.g. gateway/aggregator when idle).",
                x=i * 8,
                y=y,
                w=8,
                h=8,
                unit="percentunit",
                y_max=1,
            )
        )
        pid += 1
    y += 8

    # -------------------------------------------------- error budget & 7d burn
    panels.append(row(pid, "Error budget remaining and 7-day burn by SLO", y))
    pid += 1
    y += 1
    panels.append(
        ts(
            pid,
            "Error budget remaining (7d, clamped at 0)",
            [(f"clamp_min({rec(slo, 'error_budget_remaining')}, 0)", "{{slo_id}}") for slo in SLOS],
            "Share of the 7-day error budget left: 1 = untouched, 0 = exhausted. Dashed thresholds at 25% and 50%. "
            "SLO-6 is at 0 on the bootstrap history (vLLM target down before 09:52 and briefly at 09:54-09:58/10:38).",
            x=0,
            y=y,
            w=12,
            h=8,
            unit="percentunit",
            y_min=0,
            y_max=1,
            thresholds=[
                {"color": "red", "value": None},
                {"color": "orange", "value": 0.25},
                {"color": "green", "value": 0.5},
            ],
        )
    )
    pid += 1
    panels.append(
        ts(
            pid,
            "7-day burn rate by SLO (budget exhausted at 1x)",
            [(rec(slo, "burn_7d"), "{{slo_id}}") for slo in SLOS],
            "7-day burn rate = (1 - 7d SLI) / budget. 1x = budget fully spent over the 7d window; 6x = slow-burn "
            "threshold; 14.4x = fast-burn threshold. High values on SLO-6 are the bootstrap history described above.",
            x=12,
            y=y,
            w=12,
            h=8,
            unit="short",
            decimals=1,
            y_min=0,
            thresholds=[
                {"color": "green", "value": None},
                {"color": "orange", "value": 1},
                {"color": "red", "value": BURN_FAST},
            ],
        )
    )
    pid += 1
    y += 8

    # ----------------------------------------------------------- raw SLI inputs
    panels.append(row(pid, "Raw SLI inputs (the metrics behind the ratios)", y))
    pid += 1
    y += 1
    panels.append(
        ts(
            pid,
            "Gateway webhook results (rate/s)",
            [('sum by (result) (rate(edap_gateway_webhook_requests_total{job="edap-go-services"}[5m]))', "{{result}}")],
            "SLO-1 inputs: accepted = 202; produce_error = 503; internal_error = 500; bad_request = 400/413 "
            "(excluded from the SLI). Host Compose gateway only.",
            x=0,
            y=y,
            w=12,
            h=8,
            unit="reqps",
        )
    )
    pid += 1
    panels.append(
        ts(
            pid,
            "Aggregator outcomes and dead letters (rate/s)",
            [
                (
                    'sum by (outcome) (rate(edap_aggregator_events_processed_total{job="edap-go-services",instance="host.docker.internal:9102"}[5m]))',
                    "{{outcome}}",
                ),
                (
                    'sum(rate(edap_aggregator_dead_letters_total{job="edap-go-services",instance="host.docker.internal:9102"}[5m]))',
                    "dead_letter",
                ),
            ],
            "SLO-2 inputs: processed + suppressed + duplicate are settled (good); dead_letter is bad. "
            "Host aggregator only; retries that later settle are not failures.",
            x=12,
            y=y,
            w=12,
            h=8,
            unit="ops",
        )
    )
    pid += 1
    y += 8
    panels.append(
        ts(
            pid,
            "Kafka brokers and expected consumer-group members",
            [
                ("min(kafka_brokers)", "brokers (min)"),
                (
                    'kafka_consumergroup_members{consumergroup=~"aggregator|agent-k8s|executor"}',
                    "members {{consumergroup}}",
                ),
            ],
            "SLO-3 input: min(kafka_brokers) > 0. SLO-4 inputs: the 3 expected consumer groups need >= 1 member "
            "each; aggregator-k8s (KEDA 0 at idle) and legacy/eval groups are excluded.",
            x=0,
            y=y,
            w=12,
            h=8,
            unit="short",
            y_min=0,
        )
    )
    pid += 1
    panels.append(
        ts(
            pid,
            "Expected consumer-group lag (SLO-5 threshold 100)",
            [
                (
                    'sum by (consumergroup) (kafka_consumergroup_lag{consumergroup=~"aggregator|agent-k8s|executor"})',
                    "{{consumergroup}}",
                ),
                (
                    'sum(kafka_consumergroup_lag{consumergroup=~"aggregator|agent-k8s|executor"})',
                    "total",
                ),
            ],
            "SLO-5 input: total lag across aggregator + agent-k8s + executor must stay <= 100 (red line). "
            "aggregator-k8s and legacy/eval groups are excluded. Existing rules KubeKafkaConsumerLagFault (>100 for "
            "30s) and KafkaConsumerGroupLagHigh (>150 for 30s) page faster than this budget-based SLO.",
            x=12,
            y=y,
            w=12,
            h=8,
            unit="short",
            y_min=0,
            thresholds=[
                {"color": "green", "value": None},
                {"color": "orange", "value": 50},
                {"color": "red", "value": 100},
            ],
        )
    )
    pid += 1
    y += 8
    panels.append(
        ts(
            pid,
            "Dependency scrape targets (SLO-6 inputs, 1 = up)",
            [
                ('up{job="edap-tool-service"}', "{{job}} {{instance}}"),
                ('up{job="edap-go-services",instance="host.docker.internal:9104"}', "{{job}} {{instance}}"),
                ('up{job="edap-go-services",instance="host.docker.internal:18080"}', "{{job}} {{instance}}"),
            ],
            "SLO-6 inputs: 3 expected targets (host tool-service :9104, kind tool-service ServiceMonitor, vLLM :18080). "
            "The SLI numerator is the sum of `up` divided by the fixed count 3, so a down OR absent target counts as "
            "unavailable. kafka-exporter / lag-exporter scrape health is owned by KafkaExporterDown / "
            "PlatformLagExporterDown, not this SLO.",
            x=0,
            y=y,
            w=12,
            h=8,
            unit="short",
            y_min=0,
            y_max=1,
            decimals=0,
            thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}],
        )
    )
    pid += 1
    panels.append(
        ts(
            pid,
            "Latency context - aggregator processing P95 (not an SLO)",
            [
                (
                    '(histogram_quantile(0.95, sum by (le, outcome) (rate(edap_aggregator_process_duration_seconds_bucket{job="edap-go-services",instance="host.docker.internal:9102"}[5m]))) >= 0)',
                    "P95 {{outcome}}",
                )
            ],
            "Latency context only: the current SLOs are availability/settle/freshness objectives, not latency "
            "objectives. Aggregator processing duration is the only pipeline latency histogram exported to "
            "Prometheus; vLLM TTFT is shown on the next row.",
            x=12,
            y=y,
            w=12,
            h=8,
            unit="s",
        )
    )
    pid += 1
    y += 8

    # -------------------------------------------------------- latency context
    panels.append(row(pid, "Latency context and SLO alert routing (not SLOs)", y))
    pid += 1
    y += 1
    panels.append(
        ts(
            pid,
            "Latency context - vLLM TTFT P95 (not an SLO)",
            [("histogram_quantile(0.95, sum by (le) (rate(vllm:time_to_first_token_seconds_bucket[5m])))", "TTFT P95")],
            "Latency context only. Existing alert VLLMTTFTDegradation fires above 0.25s P95 over 1m. "
            "Agent diagnosis latency and tool-call success are not exported to Prometheus yet (see docs/slo.md).",
            x=0,
            y=y,
            w=12,
            h=10,
            unit="s",
        )
    )
    pid += 1
    mapping = [
        "### SLO alerts -> paging",
        "",
        "All 12 alerts carry `slo=\"true\"`; Alertmanager route `paging` sends them to "
        "`http://host.docker.internal:19095/webhook` (`scripts/alert_sink.py` -> `logs/paging/alerts.jsonl`). "
        "They do not match the `*Fault` route and never reach the gateway or create incidents.",
        "",
        "| SLO | fast (`critical`, 1h+5m > 14.4x) | slow (`warning`, 6h+30m > 6x) |",
        "|---|---|---|",
    ]
    for slo in SLOS:
        mapping.append(f"| {slo['n']} `{slo['id']}` | `{alert(slo, 'Fast')}` | `{alert(slo, 'Slow')}` |")
    mapping += [
        "",
        "Thresholds are recorded by `alerts/slo-rules.yaml` (group `edap-slo`); verify with "
        "`python scripts/slo_verify.py`.",
    ]
    panels.append(text(pid, "SLO alerts and paging route", "\n".join(mapping), 12, y, w=12, h=10))
    pid += 1
    y += 10

    # --------------------------------------------------------------- bottom text
    bottom = (
        "### Runbook, paging and evidence\n\n"
        "- **Runbook:** `runbooks/operations/slo-runbook.md` (per-SLO diagnosis and response); paging operations in "
        "`runbooks/operations/paging.md`.\n"
        "- **Rules:** `alerts/slo-rules.yaml` (generated by `scripts/slo_build_rules.py`, verified by "
        "`scripts/slo_verify.py`); this board is generated by `scripts/slo_build_board.py` -> "
        "`deploy/grafana/build_dashboards.py`.\n"
        "- **Paging:** `logs/paging/alerts.jsonl` (sink receipts), `logs/paging/drill-*/` (live drill evidence), "
        "`eval/results/slo-*` (rule/paging evidence).\n"
        "- **Docs:** `docs/slo.md` (objectives, measurement windows, what is NOT measured), `docs/logs.md` "
        "(Loki log aggregation and queries).\n"
        "- **Not measured yet:** agent diagnosis latency, tool-call success rate, incident MTTR / approval latency "
        "are not exported to Prometheus. Tempo traces (`edap-tracing` board) and Loki logs (datasource `loki`) cover "
        "part of that story, but they are not SLO inputs. No synthetic values are plotted on this board.\n"
        "- **Data freshness:** the 7d window is only as long as the stored history; use the 5m/30m/1h series for "
        "current state, and see `docs/slo.md` for the rollout baseline."
    )
    panels.append(text(pid, "Runbook, paging and evidence", bottom, 0, y, w=24, h=9))
    pid += 1

    links = [
        {"asDropdown": False, "icon": "dashboard", "includeVars": False, "keepTime": True, "tags": [], "targetBlank": False, "title": "EDAP - Event Pipeline", "tooltip": "", "type": "link", "url": "/d/edap-pipeline"},
        {"asDropdown": False, "icon": "dashboard", "includeVars": False, "keepTime": True, "tags": [], "targetBlank": False, "title": "EDAP - Kafka Runtime", "tooltip": "", "type": "link", "url": "/d/edap-kafka-runtime"},
        {"asDropdown": False, "icon": "dashboard", "includeVars": False, "keepTime": True, "tags": [], "targetBlank": False, "title": "EDAP - HTTP 5xx & API Health", "tooltip": "", "type": "link", "url": "/d/edap-http-health"},
        {"asDropdown": False, "icon": "dashboard", "includeVars": False, "keepTime": True, "tags": [], "targetBlank": False, "title": "EDAP - Tracing", "tooltip": "", "type": "link", "url": "/d/edap-tracing"},
    ]

    return {
        "annotations": {"list": []},
        "description": (
            "P1 SLO & error-budget board: 6 SLOs on a 7-day rolling window (gateway webhook availability, "
            "aggregator settle health, Kafka broker availability, consumer presence, consumer lag freshness, "
            "dependency scrape availability for tool-service/vLLM), their SLI ratios, error budgets, burn rates "
            "and the raw SLI inputs. All values come from the recorded `edap:slo_*` series in Prometheus; no "
            "synthetic data. See docs/slo.md."
        ),
        "editable": True,
        "fiscalYearStartMonth": 0,
        "graphTooltip": 0,
        "id": None,
        "links": links,
        "panels": panels,
        "refresh": "30s",
        "schemaVersion": 39,
        "tags": ["edap", "slo", "observability", "error-budget", "p1"],
        "templating": {"list": []},
        "time": {"from": "now-6h", "to": "now"},
        "timepicker": {},
        "timezone": "browser",
        "title": "EDAP - SLO & Error Budget",
        "uid": UID,
        "version": 1,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if deploy/grafana/dashboards/edap-slo.json is out of date")
    args = parser.parse_args(argv)
    board = build()
    text_out = json.dumps(board, indent=2, ensure_ascii=False) + "\n"
    if args.check:
        current = OUT.read_text(encoding="utf-8") if OUT.exists() else ""
        if current != text_out:
            print(f"out of sync; run `python scripts/slo_build_board.py` ({OUT})", file=sys.stderr)
            return 1
        print(f"ok: {OUT.relative_to(REPO_ROOT)} is in sync ({len(board['panels'])} panels)")
        return 0
    OUT.write_text(text_out, encoding="utf-8")
    data = [p for p in board["panels"] if p["type"] not in ("row", "text")]
    print(f"wrote {OUT.relative_to(REPO_ROOT)} ({len(board['panels'])} panels: {len(data)} data, "
          f"{sum(1 for p in board['panels'] if p['type'] == 'text')} text, {sum(1 for p in board['panels'] if p['type'] == 'row')} rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
