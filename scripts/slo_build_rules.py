#!/usr/bin/env python3
"""Generate ``alerts/slo-rules.yaml`` (SLO recording + multi-window burn alerts).

The SLO definitions live in ``SLOS`` below so the recording rules, the burn-rate
alerts, the Grafana board (``scripts/slo_build_board.py``) and the docs stay
consistent.  ``alerts/slo-rules.yaml`` is generated; edit this file and re-run:

    python scripts/slo_build_rules.py          # write alerts/slo-rules.yaml
    python scripts/slo_build_rules.py --check  # fail if the YAML is out of date

Design (shared by every SLO):

* **Window**: 7-day rolling (``slo_window: 7d``).  The kind Prometheus keeps far
  less than 30 days of data, so a 7d objective is the longest one that can be
  fully populated on this cluster.
* **Recording rules** (group ``edap-slo-recording``, every 15s) emit for each
  SLO ``edap:slo_<id>:ratio_<w>`` for w in 5m/30m/1h/6h/7d, the matching burn
  rates ``edap:slo_<id>:burn_<w>`` = (1 - ratio) / (1 - target), and
  ``edap:slo_<id>:error_budget_remaining`` = 1 - burn_7d.
* **Burn alerts** (group ``edap-slo``) are multi-window:
    - Fast: burn_1h > 14.4 AND burn_5m > 14.4, for 2m  (severity critical)
    - Slow: burn_6h > 6    AND burn_30m > 6,   for 15m (severity warning)
  At 14.4x the 7d budget would be exhausted in ~11.7h; at 6x in ~28h.
* **Missing data** (no traffic / exporter down) yields an empty or NaN SLI, so
  the burn rate is empty/NaN and the alert does not fire.  A dead scrape target
  is covered by the existing ``KafkaExporterDown`` / ``PlatformLagExporterDown``
  rules; the SLOs do not guess.
* Every SLO alert carries ``slo: "true"``, ``slo_id``, ``slo_window``,
  ``slo_target``, ``team: platform`` and a runbook link.  Alertmanager routes
  ``slo="true"`` (and ``SLO*`` names) to the local paging receiver; the
  ``*Fault -> gateway`` route is unchanged.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
OUT = REPO_ROOT / "alerts" / "slo-rules.yaml"

# Windows recorded for every SLO.  (window, subquery step for gauge SLIs)
WINDOWS = [("5m", "15s"), ("30m", "15s"), ("1h", "15s"), ("6h", "1m"), ("7d", "1m")]
WINDOW_LABEL = "7d"

BURN_FAST = 14.4
BURN_SLOW = 6.0
FAST_FOR = "2m"
SLOW_FOR = "15m"

# One entry per SLO.  ``kind`` is either "request" (good/bad counter rates) or
# "gauge" (a 0..1 indicator averaged over the window with a subquery).
SLOS = [
    {
        "n": 1,
        "id": "gateway-webhook-availability",
        "record": "gateway_webhook_availability",
        "title": "Gateway webhook availability",
        "component": "gateway",
        "target": 0.995,
        "kind": "request",
        "good": 'sum(rate(edap_gateway_webhook_requests_total{job="edap-go-services",result="accepted"}[{win}]))',
        "bad": 'sum(rate(edap_gateway_webhook_requests_total{job="edap-go-services",result=~"produce_error|internal_error"}[{win}]))',
        # A single isolated 503 at very low traffic must not page; the platform
        # rule already requires >=3 failures, the SLO requires >=2 in the short
        # window (the SLI itself stays pure: accepted / (accepted + 5xx)).
        "fast_guard": 'sum(increase(edap_gateway_webhook_requests_total{job="edap-go-services",result=~"produce_error|internal_error"}[5m])) >= 2',
        "slow_guard": 'sum(increase(edap_gateway_webhook_requests_total{job="edap-go-services",result=~"produce_error|internal_error"}[30m])) >= 2',
        "sli": "good = accepted (HTTP 202, all events produced); bad = produce_error (503) + internal_error (500). bad_request (400/413, malformed payload) is excluded from both sides: it is a client error, not availability. Host Compose gateway only (job edap-go-services, Alertmanager's target); kind gateway does not receive webhook traffic.",
    },
    {
        "n": 2,
        "id": "aggregator-settle-health",
        "record": "aggregator_settle_health",
        "title": "Aggregator settle health",
        "component": "aggregator",
        "target": 0.995,
        "kind": "request",
        "good": 'sum(rate(edap_aggregator_events_processed_total{job="edap-go-services",instance="host.docker.internal:9102",outcome=~"processed|suppressed|duplicate"}[{win}]))',
        "bad": 'sum(rate(edap_aggregator_dead_letters_total{job="edap-go-services",instance="host.docker.internal:9102"}[{win}]))',
        "sli": "good = records settled without a dead letter: outcome processed + suppressed (below aggregation threshold) + duplicate (idempotency hit). bad = dead_letter (poison record, attempts=0, or retry exhaustion). retries that later succeed count as settled; retries are not counted as failures.",
    },
    {
        "n": 3,
        "id": "kafka-broker-availability",
        "record": "kafka_broker_availability",
        "title": "Kafka broker availability",
        "component": "kafka",
        "target": 0.995,
        "kind": "gauge",
        "indicator": "(min(kafka_brokers) > bool 0)",
        "sli": "good = at least one active broker reported by kafka-exporter (min(kafka_brokers) > 0; 1 for the single-node KRaft Compose broker). If kafka-exporter is unscraped the SLI is absent (unknown, not silently good); KafkaExporterDown pages that case.",
    },
    {
        "n": 4,
        "id": "consumer-presence",
        "record": "consumer_presence",
        "title": "Consumer presence",
        "component": "consumers",
        "target": 0.99,
        "kind": "gauge",
        # fixed 3 expected groups; a group with 0 members (or a missing series)
        # counts as absent.  aggregator-k8s is excluded (KEDA scales it to 0 at
        # idle) and legacy/eval groups are ignored.
        "indicator": 'sum(kafka_consumergroup_members{consumergroup=~"aggregator|agent-k8s|executor"} > bool 0) / 3',
        "sli": "good = expected consumer groups with at least one active member, out of 3: aggregator (host Compose aggregator), agent-k8s (Python agent consumer), executor. aggregator-k8s is excluded (KEDA scales it to zero at idle); legacy agent/eval groups are ignored. 2 members of executor still count as one present group.",
    },
    {
        "n": 5,
        "id": "consumer-lag-freshness",
        "record": "consumer_lag_freshness",
        "title": "Consumer lag freshness",
        "component": "consumers",
        "target": 0.99,
        "kind": "gauge",
        "indicator": '(sum(kafka_consumergroup_lag{consumergroup=~"aggregator|agent-k8s|executor"}) <= bool 100)',
        "sli": "good = total lag across the 3 expected groups (aggregator, agent-k8s, executor) is <= 100 for the sample; bad = > 100. 100 is the existing KubeKafkaConsumerLagFault threshold. aggregator-k8s and legacy/eval groups are excluded. If kafka-exporter is unscraped the SLI is absent (unknown).",
    },
    {
        "n": 6,
        "id": "dependency-scrape-availability",
        "record": "dependency_scrape_availability",
        "title": "Dependency scrape availability (tool-service / vLLM)",
        "component": "dependencies",
        "target": 0.995,
        "kind": "gauge",
        # fixed 3 expected targets: host tool-service :9104, kind tool-service
        # ServiceMonitor, vLLM :18080.  A down OR missing target counts as
        # unavailable (numerator < 3).  kafka-exporter / lag-exporter scrape
        # health is covered by KafkaExporterDown / PlatformLagExporterDown.
        "indicator": 'sum(up{job="edap-tool-service"} or up{job="edap-go-services",instance="host.docker.internal:9104"} or up{job="edap-go-services",instance="host.docker.internal:18080"}) / 3',
        "sli": "good = expected scrape targets reporting up, out of 3: host tool-service (:9104), kind tool-service ServiceMonitor (job edap-tool-service), vLLM (:18080). A target that is down or absent counts as unavailable (fixed denominator 3). kafka-exporter and lag-exporter scrape health is owned by KafkaExporterDown / PlatformLagExporterDown, not this SLO.",
    },
]


def budget(target: float) -> float:
    return round(1.0 - target, 6)


def ratio_expr(slo: dict, win: str, step: str) -> str:
    if slo["kind"] == "request":
        # ``or vector(0)`` keeps the ratio defined when one side has no series
        # yet (e.g. no 5xx has ever been recorded, or no events in the window):
        # no traffic at all -> 0 / (0 + 0) = NaN (unknown, not a false 0% or
        # 100%); traffic with no failures -> good / good = 1.
        good = f"({slo['good'].replace('{win}', win)} or vector(0))"
        bad = f"({slo['bad'].replace('{win}', win)} or vector(0))"
        return f"{good}\n/\n({good} + {bad})"
    indicator = slo["indicator"].replace("{win}", win)
    return f"avg_over_time((\n{indicator}\n)[{win}:{step}])"


def record_name(slo: dict, suffix: str) -> str:
    return f"edap:slo_{slo['record']}:{suffix}"


def alert_name(slo: dict, burn: str) -> str:
    pascal = "".join(part.capitalize() for part in slo["id"].split("-"))
    return f"SLO{pascal}{burn}Burn"


def indented(text: str, spaces: int) -> str:
    pad = " " * spaces
    return "\n".join((pad + line) if line.strip() else "" for line in text.splitlines())


def render_recording(slo: dict) -> str:
    out = []
    out.append(f"        # ---- SLO-{slo['n']}: {slo['title']} (target {slo['target'] * 100:g}%, window {WINDOW_LABEL})")
    labels = (
        f"          labels:\n"
        f"            slo_id: {slo['id']}\n"
        f"            slo_target: \"{slo['target']:g}\"\n"
        f"            slo_window: \"{WINDOW_LABEL}\"\n"
    )
    for win, step in WINDOWS:
        out.append(
            f"        - record: {record_name(slo, 'ratio_' + win)}\n"
            f"          expr: |\n{indented(ratio_expr(slo, win, step), 12)}\n"
            f"{labels}"
        )
    for win, _step in WINDOWS:
        out.append(
            f"        - record: {record_name(slo, 'burn_' + win)}\n"
            f"          expr: |\n"
            f"            (1 - {record_name(slo, 'ratio_' + win)})\n"
            f"            /\n"
            f"            {budget(slo['target']):g}\n"
            f"{labels}"
        )
    out.append(
        f"        - record: {record_name(slo, 'error_budget_remaining')}\n"
        f"          expr: |\n"
        f"            1 - (1 - {record_name(slo, 'ratio_' + WINDOW_LABEL)})\n"
        f"            /\n"
        f"            {budget(slo['target']):g}\n"
        f"{labels}"
    )
    return "\n".join(out)


def render_alert(slo: dict, burn: str) -> str:
    is_fast = burn == "Fast"
    name = alert_name(slo, burn)
    long_w, short_w = ("1h", "5m") if is_fast else ("6h", "30m")
    threshold = BURN_FAST if is_fast else BURN_SLOW
    hold = FAST_FOR if is_fast else SLOW_FOR
    guard = slo.get("fast_guard" if is_fast else "slow_guard")
    expr = (
        f"(\n"
        f"  {record_name(slo, 'burn_' + long_w)} > {threshold:g}\n"
        f"  and\n"
        f"  {record_name(slo, 'burn_' + short_w)} > {threshold:g}\n"
        f")"
    )
    if guard:
        expr += f"\nand on()\n(\n  {guard}\n)"
    severity = "critical" if is_fast else "warning"
    if is_fast:
        summary = (
            f"SLO fast burn: {{{{ $labels.slo_id }}}} at {{{{ $value | humanize }}}}x budget "
            f"({slo['target'] * 100:g}% / {WINDOW_LABEL})"
        )
        description = (
            f"Fast burn for {{{{ $labels.slo_id }}}}: the 1h burn rate is {{{{ $value | humanize }}}}x the "
            f"{slo['target'] * 100:g}% / {WINDOW_LABEL} error budget and the 5m burn rate is also above "
            f"{threshold:g}x. At this rate the 7d budget would be exhausted in under 12h. "
            f"Check the SLO board (http://127.0.0.1:13000/d/edap-slo) and follow the SLO runbook "
            f"(runbooks/operations/slo-runbook.md#slo-{slo['n']}-{slo['id']}); the paging sink "
            f"(logs/paging/alerts.jsonl) records this notification. SLI: {slo['sli']}"
        )
    else:
        summary = (
            f"SLO slow burn: {{{{ $labels.slo_id }}}} at {{{{ $value | humanize }}}}x budget "
            f"({slo['target'] * 100:g}% / {WINDOW_LABEL})"
        )
        description = (
            f"Slow burn for {{{{ $labels.slo_id }}}}: the 6h burn rate is {{{{ $value | humanize }}}}x the "
            f"{slo['target'] * 100:g}% / {WINDOW_LABEL} error budget and the 30m burn rate is also above "
            f"{threshold:g}x. At this rate the 7d budget would be exhausted in about 28h. "
            f"Check the SLO board (http://127.0.0.1:13000/d/edap-slo) and follow the SLO runbook "
            f"(runbooks/operations/slo-runbook.md#slo-{slo['n']}-{slo['id']}); the paging sink "
            f"(logs/paging/alerts.jsonl) records this notification. SLI: {slo['sli']}"
        )
    return (
        f"        - alert: {name}\n"
        f"          expr: |\n{indented(expr, 12)}\n"
        f"          for: {hold}\n"
        f"          labels:\n"
        f"            severity: {severity}\n"
        f"            slo: \"true\"\n"
        f"            slo_id: {slo['id']}\n"
        f"            slo_window: \"{WINDOW_LABEL}\"\n"
        f"            slo_target: \"{slo['target']:g}\"\n"
        f"            slo_burn: {burn.lower()}\n"
        f"            component: {slo['component']}\n"
        f"            team: platform\n"
        f"          annotations:\n"
        f"            summary: |\n{indented(summary, 14)}\n"
        f"            description: |\n{indented(description, 14)}\n"
        f"            runbook: runbooks/operations/slo-runbook.md#slo-{slo['n']}-{slo['id']}\n"
        f"            dashboard: http://127.0.0.1:13000/d/edap-slo\n"
        f"            slo_target: \"{slo['target']:g}\"\n"
        f"            slo_window: \"{WINDOW_LABEL}\"\n"
    )


def render_yaml() -> str:
    header = """# SLO recording + multi-window burn-rate alerts for EDAP (P1 observability).
#
# GENERATED by scripts/slo_build_rules.py -- do not edit by hand; edit the SLO
# definitions in that script and re-run it.  Verify with:
#   python scripts/slo_build_rules.py --check
#
# Apply:  kubectl apply -f alerts/slo-rules.yaml
# Verify: python scripts/slo_verify.py
#         curl -s 'http://127.0.0.1:19090/api/v1/rules?type=alert'
# Docs:   docs/slo.md, runbooks/operations/slo-runbook.md
#
# Groups:
#   edap-slo-recording : SLI ratios, burn rates and error-budget remaining for
#                        6 SLOs, all on a 7-day rolling window (edap:slo_*).
#   edap-slo           : 12 burn alerts (fast: 1h+5m > 14.4x, critical, for 2m;
#                        slow: 6h+30m > 6x, warning, for 15m).  Every alert has
#                        the label slo="true" and is routed by Alertmanager to
#                        the local paging receiver; the *Fault -> gateway route
#                        and the null fallback are untouched.
#
# Routing note: these alerts deliberately do NOT go to the gateway webhook, so
# SLO pages never create EDAP incidents.  Platform*/Kafka*/SLO* alerts page the
# local sink (scripts/alert_sink.py -> logs/paging/alerts.jsonl).
#
# SLI sources: host Compose gateway/aggregator (job edap-go-services), kafka-exporter
# (job kafka-exporter), Prometheus `up` for the tool-service/vLLM targets.  No
# metric is invented; see docs/slo.md for what is NOT measured.
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: slo-rules
  namespace: monitoring
  labels:
    release: monitoring
    app.kubernetes.io/part-of: edap
    app.kubernetes.io/component: slo
spec:
  groups:
    - name: edap-slo-recording
      interval: 15s
      rules:
"""
    rec = "\n".join(render_recording(s) + "\n" for s in SLOS)
    alerts = "\n".join(render_alert(s, b) + "\n" for s in SLOS for b in ("Fast", "Slow"))
    return (
        header
        + rec
        + "    - name: edap-slo\n      interval: 15s\n      rules:\n"
        + alerts
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="fail if alerts/slo-rules.yaml is out of date")
    args = parser.parse_args(argv)
    text = render_yaml()
    if args.check:
        current = OUT.read_text(encoding="utf-8") if OUT.exists() else ""
        if current != text:
            print(f"out of sync; run `python scripts/slo_build_rules.py` ({OUT})", file=sys.stderr)
            return 1
        print(f"ok: {OUT.relative_to(REPO_ROOT)} is in sync ({len(SLOS)} SLOs, {len(SLOS) * 11} recording rules + {len(SLOS) * 2} alerts)")
        return 0
    OUT.write_text(text, encoding="utf-8")
    print(f"wrote {OUT.relative_to(REPO_ROOT)} ({len(SLOS)} SLOs, {len(SLOS) * 11} recording rules + {len(SLOS) * 2} alerts, {len(text.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
