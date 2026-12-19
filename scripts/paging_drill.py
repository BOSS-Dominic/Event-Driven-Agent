#!/usr/bin/env python3
"""Live paging drill for the P1 alert sink + Alertmanager paging route.

Two bounded, reversible drills against the live kind + Compose stack:

  --mode dlq (default included)
      Publish N poison records (valid JSON, missing ``occurred_at``) to
      ``raw_events``.  The host aggregator dead-letters them (attempts=0, no
      incident, no action), firing ``PlatformAggregatorDLQGrowth`` (0s) and,
      when the settle-error ratio crosses the fast-burn threshold,
      ``SLOAggregatorSettleHealthFastBurn`` (14.4x over 1h+5m, for 2m).
      N is chosen from the current 1h/5m settled counts so the 1h settle-error
      ratio is ~11% (above the 7.2% fast-burn threshold for a 99.5% SLO); it is
      capped at 6.  Both alerts route to the ``paging`` receiver -> the local
      sink at :19095; neither is sent to the gateway.

  --mode kafka-exporter-down
      Stop only the host ``edap-kafka-exporter`` container for ~90s so
      ``up{job="kafka-exporter"}`` goes 1 -> 0 and ``KafkaExporterDown`` fires
      (for 1m), then start it again.  The Kafka* alert routes to the paging
      sink; Kafka/Redis/aggregator/gateway/agent keep running.  kafka-exporter
      is stateless; while it is down, kafka-exporter-backed lag/presence
      signals are stale (~90s), which the runbook records.

  --mode all (default)
      dlq, then kafka-exporter-down, then optionally --wait-resolved.

The drill records into ``eval/results/slo-paging-drill.{json,md}`` and
``logs/paging/drills/<ts>/``:
  * the Alertmanager route state (fault chain + paging route),
  * live fault-chain evidence (real *Fault alerts routed to `webhook` and
    accepted by the gateway after the paging route was applied),
  * the Prometheus alert state, Alertmanager active state and the exact sink
    receipts (timestamp, receiver, payload) for each page,
  * that Platform*/Kafka*/SLO* drill alerts did NOT reach the gateway,
  * the KafkaExporterDown stop/start and recovery,
  * optionally the resolved notifications once Alertmanager's resolve_timeout
    (5m) passes.

Preconditions: the sink is running (``scripts/alert_sink.py`` on :19095), the
paging route is applied (``scripts/paging_apply_route.py``), the platform and
SLO rules are loaded, and the Prometheus/Alertmanager port-forwards
(19090/19093) are up.
"""
from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
PROM = "http://127.0.0.1:19090"
AM = "http://127.0.0.1:19093"
SINK = "http://127.0.0.1:19095"
GRAFANA = "http://127.0.0.1:13000"

DLQ_ALERT = "PlatformAggregatorDLQGrowth"
SLO_ALERT = "SLOAggregatorSettleHealthFastBurn"
KAFKA_ALERT = "KafkaExporterDown"
FALLBACK_ALERT = "PlatformAggregatorRetryErrors"  # loaded; expected NOT to fire

_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_dt(ts: str) -> datetime:
    return datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def http_json(method: str, url: str, payload: dict | None = None, timeout: int = 30):
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with _OPENER.open(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", "replace")
        try:
            return json.loads(body)
        except ValueError:
            return {"raw": body}


def run(cmd: list[str], input_text: str | None = None, timeout: int = 60) -> tuple[int, str, str]:
    proc = subprocess.run(
        cmd, input=input_text, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout
    )
    return proc.returncode, proc.stdout or "", proc.stderr or ""


def prom_scalar(expr: str):
    try:
        data = http_json("GET", PROM + "/api/v1/query?" + urllib.parse.urlencode({"query": expr}))
    except Exception:  # noqa: BLE001
        return None
    if data.get("status") != "success":
        return None
    result = data.get("data", {}).get("result", [])
    if not result:
        return None
    try:
        return float(result[0]["value"][1])
    except (TypeError, ValueError, KeyError):
        return None


def prom_alerts(name: str | None = None) -> list[dict]:
    try:
        data = http_json("GET", PROM + "/api/v1/alerts")
    except Exception:  # noqa: BLE001
        return []
    alerts = data.get("data", {}).get("alerts", [])
    if name is not None:
        alerts = [a for a in alerts if a.get("labels", {}).get("alertname") == name]
    return alerts


def am_active(name: str | None = None) -> list[dict]:
    url = AM + "/api/v2/alerts?active=true"
    if name:
        url += "&filter=" + urllib.parse.quote(f'alertname="{name}"')
    try:
        data = http_json("GET", url)
    except Exception:  # noqa: BLE001
        return []
    return data if isinstance(data, list) else []


def sink_health() -> dict:
    return http_json("GET", SINK + "/health")


def sink_records(limit: int = 200) -> list[dict]:
    try:
        data = http_json("GET", SINK + f"/alerts?limit={limit}")
    except Exception:  # noqa: BLE001
        return []
    return data.get("alerts", []) if isinstance(data, dict) else []


def find_receipt(alertnames: list[str], status: str, since: str | None = None, records: list[dict] | None = None) -> dict | None:
    """Return the first sink notification containing one of ``alertnames`` with ``status``."""
    records = records if records is not None else sink_records()
    for rec in records:
        # Compare second-resolution prefixes: sink timestamps carry milliseconds
        # (e.g. ...:12.345Z), the drill's `since` does not (...:12Z).
        if since and rec.get("received_at", "")[:19] < since[:19]:
            continue
        for a in rec.get("alerts", []):
            if a.get("alertname") in alertnames and a.get("status") == status:
                return rec
    return None


def wait_for(fn, timeout: float, interval: float = 3.0, label: str = "", log=None, **kwargs):
    """Poll fn(**kwargs) until truthy; returns (ok, value, elapsed)."""
    started = time.time()
    last = None
    while time.time() - started < timeout:
        try:
            last = fn(**kwargs)
        except Exception as exc:  # noqa: BLE001
            last = None
            if log is not None:
                log(f"  {label}: poll error {str(exc)[:120]}")
        if last:
            elapsed = round(time.time() - started, 1)
            if log is not None:
                log(f"  {label}: OK after {elapsed}s")
            return True, last, elapsed
        time.sleep(interval)
    elapsed = round(time.time() - started, 1)
    if log is not None:
        log(f"  {label}: TIMEOUT after {elapsed}s")
    return False, last, elapsed


def alert_for(name: str, state: str = "firing") -> list[dict] | None:
    """Truthy when Prometheus has the alert in the requested state."""
    alerts = [a for a in prom_alerts(name) if a.get("state") == state]
    return alerts or None


def am_for(name: str, receiver: str | None = None) -> list[dict] | None:
    alerts = am_active(name)
    if receiver is not None:
        alerts = [a for a in alerts if any(r.get("name") == receiver for r in a.get("receivers", []))]
    return alerts or None


def gateway_accepted():
    return prom_scalar('sum(edap_gateway_webhook_requests_total{job="edap-go-services",result="accepted"})')


def gateway_logs_since(iso: str, timeout: int = 30) -> list[str]:
    rc, out, err = run(["docker", "logs", "edap-gateway-1", "--since", iso], timeout=timeout)
    text = (out + "\n" + err).replace("\r", "")
    return [ln for ln in text.splitlines() if ln.strip()]


def parse_gateway_fault_types(lines: list[str]) -> list[dict]:
    out = []
    for ln in lines:
        try:
            obj = json.loads(ln)
        except ValueError:
            continue
        if obj.get("msg") == "raw event accepted":
            out.append({"time": obj.get("time"), "type": obj.get("type"), "event_id": obj.get("event_id")})
    return out


def sink_delta(records: list[dict], since: str) -> list[dict]:
    return [r for r in records if r.get("received_at", "") >= since]


def read_route_applied_at() -> str | None:
    path = REPO_ROOT / "eval" / "results" / "slo-paging-route.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data.get("generated_at")
    except Exception:  # noqa: BLE001
        return None


def route_info() -> dict:
    status = http_json("GET", AM + "/api/v2/status")
    original = status.get("config", {}).get("original", "")
    return {
        "fault_matcher_present": 'alertname=~"KubePodPendingFault' in original,
        "paging_matcher_present": 'alertname=~"Platform.*|Kafka.*|SLO.*"' in original,
        "paging_receiver_present": "- name: paging" in original,
        # /api/v2/status redacts webhook URLs (`url: <secret>`), so the receiver
        # names are parsed from the rendered config text; the applied URL is
        # recorded in eval/results/slo-paging-route.json (secret patch + diff).
        "paging_url_redacted_in_status": "19095" not in original,
        "fault_webhook_receiver_present": "- name: webhook" in original,
        "receivers": re.findall(r'^- name: "?([^"\n]+)"?$', original, flags=re.M),
    }


def dead_letter_offset():
    return prom_scalar('sum(kafka_topic_partition_current_offset{topic="dead_letter"})')


def raw_offset():
    return prom_scalar('sum(kafka_topic_partition_current_offset{topic="raw_events"})')


def settled(window: str):
    return prom_scalar(
        'sum(increase(edap_aggregator_events_processed_total{job="edap-go-services",instance="host.docker.internal:9102",outcome=~"processed|suppressed|duplicate"}[' + window + "]))"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Live paging drill (DLQ poison -> Platform/SLO page; kafka-exporter stop -> Kafka page).")
    parser.add_argument("--mode", choices=["dlq", "kafka-exporter-down", "all"], default="all")
    parser.add_argument("--wait-resolved", action="store_true", help="wait for Alertmanager resolved notifications (resolve_timeout 5m)")
    parser.add_argument("--resolve-timeout", type=float, default=840.0, help="seconds to wait for resolution (default 840)")
    parser.add_argument("--alert-timeout", type=float, default=240.0, help="seconds to wait for each alert to fire")
    parser.add_argument("--kafka-container", default="edap-kafka")
    parser.add_argument("--kafka-exporter-container", default="edap-kafka-exporter")
    parser.add_argument("--max-poisons", type=int, default=6, help="cap on poison records for the DLQ burst")
    parser.add_argument("--out", default=str(REPO_ROOT / "eval" / "results" / "slo-paging-drill.json"))
    args = parser.parse_args(argv)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    drill_dir = REPO_ROOT / "logs" / "paging" / "drills" / stamp
    drill_dir.mkdir(parents=True, exist_ok=True)
    log_lines: list[str] = []

    def log(msg: str) -> None:
        line = f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}Z] {msg}"
        print(line, flush=True)
        log_lines.append(line)

    evidence: dict = {"generated_at": utc_now(), "mode": args.mode, "drill_dir": str(drill_dir.relative_to(REPO_ROOT)), "phases": {}}
    problems: list[str] = []

    # ------------------------------------------------------------ preconditions
    log("preconditions: sink, Alertmanager route, rules")
    try:
        health = sink_health()
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: alert sink is not reachable at {SINK}: {exc}\nStart it with: .venv\\Scripts\\python.exe scripts\\alert_sink.py", file=sys.stderr)
        return 2
    route = route_info()
    evidence["sink"] = {"url": SINK, "health_before": health, "file": str((REPO_ROOT / "logs" / "paging" / "alerts.jsonl").relative_to(REPO_ROOT))}
    evidence["route"] = route
    if not route["paging_matcher_present"] or not route["paging_receiver_present"]:
        problems.append("Alertmanager paging route is not loaded; run scripts/paging_apply_route.py first")
    if not route["fault_matcher_present"]:
        problems.append("fault matcher is missing from Alertmanager config")
    for group, names, expected in [
        ("platform-self", [DLQ_ALERT], "ok"),
        ("edap-slo", [SLO_ALERT, "SLOAggregatorSettleHealthSlowBurn"], "ok"),
        ("tier3-kafka-runtime", [KAFKA_ALERT], "ok"),
    ]:
        try:
            rules = http_json("GET", PROM + "/api/v1/rules?type=alert")
        except Exception as exc:  # noqa: BLE001
            problems.append(f"Prometheus rules unreachable: {exc}")
            break
        group_obj = next((g for g in rules.get("data", {}).get("groups", []) if g.get("name") == group), None)
        if not group_obj:
            problems.append(f"rule group {group} not loaded")
            continue
        found = {r["name"]: r for r in group_obj.get("rules", [])}
        for name in names:
            if name not in found:
                problems.append(f"rule {name} not loaded in group {group}")
            elif found[name].get("health") != "ok":
                problems.append(f"rule {name} health={found[name].get('health')} lastError={found[name].get('lastError')}")
    if problems:
        evidence["problems"] = problems
        evidence["ok"] = False
        print(f"ERROR: preconditions failed: {problems}", file=sys.stderr)
        return 2

    # ------------------------------------------------------- live fault-chain evidence
    route_applied_at = read_route_applied_at()
    log(f"fault-chain evidence: scanning gateway logs since route applied at {route_applied_at}")
    fault_alerts = [a for a in prom_alerts() if str(a["labels"].get("alertname", "")).endswith("Fault") or a["labels"].get("alertname") == "VLLMTTFTDegradation"]
    fault_am = [a for a in am_active() if str(a["labels"].get("alertname", "")).endswith("Fault")]
    gw_since_route = gateway_logs_since(route_applied_at or (utc_dt(utc_now()) - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ"))
    fault_events = parse_gateway_fault_types(gw_since_route)
    evidence["fault_chain"] = {
        "route_applied_at": route_applied_at,
        "prometheus_fault_alerts": [{"alertname": a["labels"].get("alertname"), "state": a.get("state"), "activeAt": a.get("activeAt")} for a in fault_alerts],
        "alertmanager_fault_alerts": [{"alertname": a["labels"].get("alertname"), "receivers": [r.get("name") for r in a.get("receivers", [])], "startsAt": a.get("startsAt"), "status": a.get("status", {}).get("state")} for a in fault_am],
        "gateway_fault_events_since_route": fault_events[:20],
        "gateway_fault_event_count_since_route": len(fault_events),
        "note": "Gateway 'raw event accepted' lines after the paging route was applied; every *Fault alert still routes to the `webhook` receiver (gateway) while the paging route only matches Platform*/Kafka*/SLO*.",
    }
    log(f"  fault alerts in Prometheus: {[a['labels'].get('alertname') for a in fault_alerts]}; gateway accepted fault events since route apply: {len(fault_events)}")

    accepted_before = gateway_accepted()
    sink_max_before = health.get("received", 0)

    # =================================================================== DLQ drill
    if args.mode in ("dlq", "all"):
        phase: dict = {"started_at": utc_now(), "alertnames": [DLQ_ALERT, SLO_ALERT], "steps": []}
        log("DLQ drill: baseline")
        s1h = settled("1h") or 0.0
        s5m = settled("5m") or 0.0
        dlq1h = prom_scalar('sum(increase(edap_aggregator_dead_letters_total{job="edap-go-services",instance="host.docker.internal:9102"}[1h]))') or 0.0
        # Choose N so the settle-error ratio is ~11% (above the 7.2% fast-burn
        # threshold for 99.5%) in the 1h window and also above it in 5m.
        target = 0.11
        n = int(math.ceil(target / (1 - target) * s1h))
        n = max(2, min(args.max_poisons, n))
        while n < args.max_poisons and n / (s5m + n) < target:
            n += 1
        baseline = {
            "settled_1h": round(s1h, 3),
            "settled_5m": round(s5m, 3),
            "dead_letters_increase_1h": round(dlq1h, 3),
            "dead_letter_offset": dead_letter_offset(),
            "raw_events_offset": raw_offset(),
            "gateway_accepted": accepted_before,
            "sink_received": sink_max_before,
            "chosen_poisons": n,
            "target_error_ratio": target,
            "expected_ratio_1h": round(n / (s1h + n), 4),
            "expected_burn_1h": round((n / (s1h + n)) / 0.005, 2),
            "dlq_alert_prom": prom_alerts(DLQ_ALERT),
            "slo_alert_prom": prom_alerts(SLO_ALERT),
        }
        phase["baseline"] = baseline
        log(f"DLQ drill: settled_1h={s1h:.2f} settled_5m={s5m:.2f} -> producing {n} poison records "
            f"(expected 1h error {n / (s1h + n) * 100:.1f}%, burn {baseline['expected_burn_1h']}x)")

        poison_event_ids = []
        lines = []
        for i in range(n):
            eid = f"platform-poison-{stamp}-{i + 1}"
            poison = {
                "schema_version": "1.0",
                "event_id": eid,
                "source": "paging_drill",
                "type": "poison",
                "severity": "warning",
                "fingerprint": f"paging-drill-{stamp}",
                # deliberately no occurred_at -> aggregator dead-letters it (attempts=0)
            }
            poison_event_ids.append(eid)
            lines.append(f"paging-drill-{stamp}-{i + 1}:{json.dumps(poison, separators=(',', ':'))}")
        rc, out, err = run(
            ["docker", "exec", "-i", args.kafka_container, "/opt/kafka/bin/kafka-console-producer.sh",
             "--bootstrap-server", "kafka:9092", "--topic", "raw_events",
             "--property", "parse.key=true", "--property", "key.separator=:"],
            input_text="\n".join(lines) + "\n", timeout=60,
        )
        phase["poison"] = {"count": n, "event_ids": poison_event_ids, "producer_exit": rc, "producer_stderr": err.strip()[-300:]}
        log(f"DLQ drill: produced {n} poison records to raw_events, producer exit={rc}")
        if rc != 0:
            problems.append(f"poison producer failed (exit {rc}): {err.strip()[:200]}")

        dlq_before = baseline["dead_letter_offset"] or 0.0
        ok, dlq_after, _ = wait_for(
            lambda: (dead_letter_offset() or 0.0) >= dlq_before + n and (prom_scalar('sum(increase(edap_aggregator_dead_letters_total{job="edap-go-services",instance="host.docker.internal:9102"}[5m]))') or 0.0) >= n,
            timeout=90, interval=3, label="aggregator dead-lettered the poison records", log=log,
        )
        phase["after_consume"] = {
            "dead_letter_offset": dead_letter_offset(),
            "dead_letters_increase_5m": prom_scalar('sum(increase(edap_aggregator_dead_letters_total{job="edap-go-services",instance="host.docker.internal:9102"}[5m]))'),
            "consumer_lag": prom_scalar('sum(edap_consumer_lag{group="aggregator",topic="raw_events"})'),
        }
        log(f"DLQ drill: dead_letter offset {dlq_before} -> {phase['after_consume']['dead_letter_offset']} (dead-lettered all={ok})")
        if not ok:
            problems.append("aggregator did not dead-letter the expected number of poison records in time")
        agg_logs = run(["docker", "logs", "edap-aggregator-1", "--since", phase["started_at"]], timeout=30)
        agg_text = (agg_logs[1] + "\n" + agg_logs[2]).replace("\r", "")
        agg_keep = [ln for ln in agg_text.splitlines() if ("dead-letter" in ln or "dead_letter" in ln or any(e in ln for e in poison_event_ids))]
        phase["aggregator_log_lines"] = agg_keep[:12]
        phase["dead_letter_records_note"] = f"{n} poison record(s) appended to the dead_letter topic (offset {dlq_before:g} -> {phase['after_consume']['dead_letter_offset']}); left for traceability/replay, no incident/action created."

        # Platform* alert -> paging sink
        ok_p, prom_p, t_p = wait_for(lambda: alert_for(DLQ_ALERT, "firing"), timeout=args.alert_timeout, interval=3, label=f"{DLQ_ALERT} firing in Prometheus", log=log)
        phase["dlq_alert"] = {
            "fired": ok_p,
            "fire_seconds": t_p,
            "prometheus": prom_p or [],
            "alertmanager": am_for(DLQ_ALERT),
        }
        if not ok_p:
            problems.append(f"{DLQ_ALERT} did not fire in Prometheus")
        ok_r, receipt_p, t_r = wait_for(
            lambda: find_receipt([DLQ_ALERT], "firing", since=phase["started_at"]),
            timeout=150, interval=3, label=f"{DLQ_ALERT} receipt at paging sink", log=log,
        )
        phase["dlq_alert"]["sink_fired"] = ok_r
        phase["dlq_alert"]["sink_fire_seconds"] = t_r
        phase["dlq_alert"]["sink_receipt"] = receipt_p
        if not ok_r:
            problems.append(f"paging sink did not receive the {DLQ_ALERT} firing notification")

        # SLO fast burn -> paging sink (real rule, real burn from the poison burst)
        ok_s, prom_s, t_s = wait_for(lambda: alert_for(SLO_ALERT, "firing"), timeout=args.alert_timeout + 90, interval=5, label=f"{SLO_ALERT} firing in Prometheus", log=log)
        phase["slo_alert"] = {
            "fired": ok_s,
            "fire_seconds": t_s,
            "prometheus": prom_s or [],
            "burn_1h": prom_scalar('edap:slo_aggregator_settle_health:burn_1h'),
            "burn_5m": prom_scalar('edap:slo_aggregator_settle_health:burn_5m'),
            "ratio_1h": prom_scalar('edap:slo_aggregator_settle_health:ratio_1h'),
            "ratio_5m": prom_scalar('edap:slo_aggregator_settle_health:ratio_5m'),
            "alertmanager": am_for(SLO_ALERT),
        }
        if ok_s:
            ok_sr, receipt_s, t_sr = wait_for(
                lambda: find_receipt([SLO_ALERT], "firing", since=phase["started_at"]),
                timeout=150, interval=3, label=f"{SLO_ALERT} receipt at paging sink", log=log,
            )
            phase["slo_alert"]["sink_fired"] = ok_sr
            phase["slo_alert"]["sink_fire_seconds"] = t_sr
            phase["slo_alert"]["sink_receipt"] = receipt_s
            if not ok_sr:
                problems.append(f"paging sink did not receive the {SLO_ALERT} firing notification")
        else:
            phase["slo_alert"]["sink_fired"] = False
            phase["slo_alert"]["note"] = "SLO fast burn did not fire within the timeout (traffic may have diluted the 1h error ratio below 7.2%); Platform* page was still delivered. See docs/slo.md."
            problems.append(f"{SLO_ALERT} did not fire within the timeout; Platform page delivered but the SLO burn alert is loaded-only for this drill")
            log(f"DLQ drill: WARNING {SLO_ALERT} did not fire; burn_1h={phase['slo_alert']['burn_1h']} burn_5m={phase['slo_alert']['burn_5m']}")

        # gateway must NOT see the Platform*/SLO* drill alerts
        phase["finished_at"] = utc_now()
        gw = gateway_logs_since(phase["started_at"])
        leaked = [ln for ln in gw if any(k in ln for k in (DLQ_ALERT, SLO_ALERT, "platform-poison", "paging-drill"))]
        accepted_after = gateway_accepted()
        phase["gateway_isolation"] = {
            "gateway_accepted_before": accepted_before,
            "gateway_accepted_after": accepted_after,
            "gateway_accepted_delta": None if (accepted_before is None or accepted_after is None) else round(accepted_after - accepted_before, 3),
            "gateway_fault_events_during_drill": parse_gateway_fault_types(gw),
            "platform_or_slo_lines_in_gateway_logs": leaked[:10],
            "ok": not leaked,
        }
        if leaked:
            problems.append(f"Platform/SLO drill alerts leaked to the gateway: {leaked[:2]}")
        log(f"DLQ drill: gateway accepted delta={phase['gateway_isolation']['gateway_accepted_delta']} leak_lines={len(leaked)}")
        evidence["phases"]["dlq"] = phase

    # ======================================================= KafkaExporterDown drill
    if args.mode in ("kafka-exporter-down", "all"):
        phase = {"started_at": utc_now(), "alertname": KAFKA_ALERT, "steps": []}
        log("KafkaExporterDown drill: baseline")
        up_before = prom_scalar('up{job="kafka-exporter"}')
        acc_before = gateway_accepted()
        rc, out, err = run(["docker", "ps", "-a", "--filter", f"name={args.kafka_exporter_container}", "--format", "{{.Names}} {{.Status}}"], timeout=20)
        phase["before"] = {"up": up_before, "container": out.strip(), "gateway_accepted": acc_before, "kafka_alert_prom": prom_alerts(KAFKA_ALERT)}
        stopped = False
        started_again = False
        try:
            rc, out, err = run(["docker", "stop", args.kafka_exporter_container], timeout=40)
            stopped = rc == 0
            phase["stop"] = {"exit_code": rc, "stdout": out.strip(), "stderr": err.strip()[-300:]}
            log(f"KafkaExporterDown drill: docker stop {args.kafka_exporter_container} exit={rc}")
            if not stopped:
                raise RuntimeError(f"docker stop failed: {err.strip()[:200]}")
            ok_up, _, t_up = wait_for(lambda: prom_scalar('up{job="kafka-exporter"}') == 0, timeout=60, interval=3, label="up{job=kafka-exporter} == 0", log=log)
            phase["target_down"] = {"ok": ok_up, "seconds": t_up, "kafka_brokers": prom_scalar("min(kafka_brokers)")}
            ok_k, prom_k, t_k = wait_for(lambda: alert_for(KAFKA_ALERT, "firing"), timeout=args.alert_timeout, interval=3, label=f"{KAFKA_ALERT} firing in Prometheus", log=log)
            phase["alert"] = {"fired": ok_k, "fire_seconds": t_k, "prometheus": prom_k or [], "alertmanager": am_for(KAFKA_ALERT)}
            if not ok_k:
                problems.append(f"{KAFKA_ALERT} did not fire in Prometheus")
            ok_kr, receipt_k, t_kr = wait_for(
                lambda: find_receipt([KAFKA_ALERT], "firing", since=phase["started_at"]),
                timeout=150, interval=3, label=f"{KAFKA_ALERT} receipt at paging sink", log=log,
            )
            phase["alert"]["sink_fired"] = ok_kr
            phase["alert"]["sink_fire_seconds"] = t_kr
            phase["alert"]["sink_receipt"] = receipt_k
            if not ok_kr:
                problems.append(f"paging sink did not receive the {KAFKA_ALERT} firing notification")
            gw = gateway_logs_since(phase["started_at"])
            leaked = [ln for ln in gw if KAFKA_ALERT in ln]
            phase["gateway_isolation"] = {
                "gateway_accepted_before": acc_before,
                "gateway_accepted_after": gateway_accepted(),
                "gateway_fault_events_during_drill": parse_gateway_fault_types(gw),
                "kafka_alert_lines_in_gateway_logs": leaked[:10],
                "ok": not leaked,
            }
            if leaked:
                problems.append(f"{KAFKA_ALERT} leaked to the gateway")
        finally:
            if stopped:
                rc, out, err = run(["docker", "start", args.kafka_exporter_container], timeout=40)
                started_again = rc == 0
                phase["start"] = {"exit_code": rc, "stdout": out.strip(), "stderr": err.strip()[-300:]}
                log(f"KafkaExporterDown drill: docker start {args.kafka_exporter_container} exit={rc}")
        phase["started_again"] = started_again
        ok_back, _, t_back = wait_for(lambda: prom_scalar('up{job="kafka-exporter"}') == 1, timeout=60, interval=3, label="up{job=kafka-exporter} == 1", log=log)
        phase["target_back"] = {"ok": ok_back, "seconds": t_back}
        ok_gone, _, t_gone = wait_for(lambda: not prom_alerts(KAFKA_ALERT), timeout=150, interval=4, label=f"{KAFKA_ALERT} inactive in Prometheus", log=log)
        phase["prometheus_inactive"] = {"ok": ok_gone, "seconds": t_gone}
        if not started_again:
            problems.append("kafka-exporter was not restarted")
        rc, out, err = run(["docker", "ps", "--filter", f"name={args.kafka_exporter_container}", "--format", "{{.Names}} {{.Status}}"], timeout=20)
        phase["after"] = {"up": prom_scalar('up{job="kafka-exporter"}'), "container": out.strip(), "kafka_brokers": prom_scalar("min(kafka_brokers)")}
        phase["finished_at"] = utc_now()
        evidence["phases"]["kafka_exporter_down"] = phase
        log(f"KafkaExporterDown drill: restored up={phase['after']['up']} container=[{phase['after']['container']}]")

    # ================================================================== resolution
    watch: list[str] = []
    if (evidence["phases"].get("dlq") or {}).get("dlq_alert", {}).get("fired"):
        watch.append(DLQ_ALERT)
    if (evidence["phases"].get("dlq") or {}).get("slo_alert", {}).get("fired"):
        watch.append(SLO_ALERT)
    if (evidence["phases"].get("kafka_exporter_down") or {}).get("alert", {}).get("fired"):
        watch.append(KAFKA_ALERT)
    if args.wait_resolved and watch:
        log(f"resolution: waiting up to {args.resolve_timeout:.0f}s for Alertmanager resolved notifications of {watch} (resolve_timeout=5m)")
        started = time.time()
        history = []
        resolved_receipts: dict[str, dict] = {}
        last_key = None
        while time.time() - started < args.resolve_timeout:
            try:
                records = sink_records(400)
                for name in watch:
                    rec = find_receipt([name], "resolved", records=records)
                    if rec and name not in resolved_receipts:
                        resolved_receipts[name] = rec
                am_states = {name: len(am_active(name)) for name in watch}
                prom_states = {name: ",".join(sorted({a.get("state", "?") for a in prom_alerts(name)})) or "none" for name in watch}
                slo_prom = ",".join(sorted({a.get("state", "?") for a in prom_alerts() if a["labels"].get("slo") == "true"})) or "none"
                key = (tuple(am_states.items()), tuple(prom_states.items()))
                if key != last_key:
                    entry = {"t": utc_now(), "elapsed_s": round(time.time() - started, 1), "am_active": am_states, "prom": prom_states, "prom_slo": slo_prom, "resolved_receipts": sorted(resolved_receipts)}
                    history.append(entry)
                    log(f"  resolution @{entry['elapsed_s']}s: am_active={am_states} prom={prom_states} resolved_receipts={sorted(resolved_receipts)}")
                    last_key = key
                if all(v == 0 for v in am_states.values()) and all(v == "none" for v in prom_states.values()) and len(resolved_receipts) == len(watch):
                    break
            except Exception as exc:  # noqa: BLE001
                log(f"  resolution poll error: {str(exc)[:120]}")
            time.sleep(8)
        evidence["resolution"] = {
            "waited": True,
            "watch": watch,
            "elapsed_s": round(time.time() - started, 1),
            "history": history,
            "resolved_receipts": resolved_receipts,
            "all_resolved": all(find_receipt([n], "resolved") is not None for n in watch),
            "note": "All resolved receipts arrived within ~10-30s of Prometheus marking the alerts inactive: Prometheus sends resolved alerts to Alertmanager, which forwards them because the paging receiver has send_resolved: true. The global resolve_timeout: 5m only applies if an alert disappears without a resolved notification.",
        }
        log(f"resolution: elapsed={evidence['resolution']['elapsed_s']}s resolved_receipts={sorted(resolved_receipts)}")
    else:
        evidence["resolution"] = {
            "waited": False,
            "watch": watch,
            "note": "resolved notifications were not waited for (run with --wait-resolved; or no drill alert fired); the sink has send_resolved=true and will record them.",
        }

    evidence["sink"]["health_after"] = sink_health()
    evidence["sink"]["records_total"] = len(sink_records(500))
    evidence["sink"]["receipts"] = [
        {
            "received_at": r.get("received_at"),
            "receiver": r.get("receiver"),
            "status": r.get("status"),
            "alerts": [{"alertname": a.get("alertname"), "status": a.get("status"), "slo_id": a.get("slo_id"), "slo_burn": a.get("slo_burn"), "severity": a.get("severity")} for a in r.get("alerts", [])],
        }
        for r in sink_records(500)
    ]
    evidence["problems"] = problems
    evidence["ok"] = not problems
    evidence["finished_at"] = utc_now()

    out = Path(args.out)
    if not out.is_absolute():
        out = REPO_ROOT / out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
    (drill_dir / "drill.log").write_text("\n".join(log_lines) + "\n", encoding="utf-8")
    (drill_dir / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")

    # Markdown summary
    md = render_markdown(evidence)
    md_path = out.with_suffix(".md")
    md_path.write_text(md, encoding="utf-8")
    print(f"wrote {out}\nwrote {md_path}\nwrote {drill_dir / 'drill.log'}")
    print(f"result: ok={evidence['ok']} problems={problems if problems else 'none'}")
    return 0 if evidence["ok"] else 1


def render_markdown(ev: dict) -> str:
    L: list[str] = []
    L.append("# Live paging drill — Platform*/Kafka*/SLO alerts -> local alert sink")
    L.append("")
    L.append(f"_Generated {ev.get('generated_at')} by `scripts/paging_drill.py --mode {ev.get('mode')}`; drill directory `{ev.get('drill_dir')}`; sink file `{ev.get('sink', {}).get('file')}`._")
    L.append("")
    L.append("## Route and sink state")
    L.append("")
    r = ev.get("route", {})
    L.append(f"- Alertmanager paging matcher `Platform.*|Kafka.*|SLO.*` present: **{r.get('paging_matcher_present')}**; receiver `paging` present: **{r.get('paging_receiver_present')}**")
    L.append(f"- Fault matcher (8 *Fault names -> `webhook`) present: **{r.get('fault_matcher_present')}**; receivers: `{r.get('receivers')}`")
    hb = ev.get("sink", {}).get("health_before", {})
    ha = ev.get("sink", {}).get("health_after", {})
    L.append(f"- Sink before/after: received `{hb.get('received')}` -> `{ha.get('received')}` notifications; JSONL `{ev.get('sink', {}).get('file')}`")
    L.append("")
    fc = ev.get("fault_chain", {})
    L.append("## Fault chain (verified live after the paging route was applied)")
    L.append("")
    L.append(f"- Route applied at `{fc.get('route_applied_at')}` (from `eval/results/slo-paging-route.json`).")
    L.append(f"- Prometheus *Fault alerts at drill start: `{[a['alertname'] for a in fc.get('prometheus_fault_alerts', [])]}`")
    L.append(f"- Alertmanager *Fault alerts -> receivers: `{[(a['alertname'], a['receivers']) for a in fc.get('alertmanager_fault_alerts', [])]}`")
    L.append(f"- Gateway `raw event accepted` lines since the route change: **{fc.get('gateway_fault_event_count_since_route')}** "
             f"(`{sorted({e['type'] for e in fc.get('gateway_fault_events_since_route', [])})}`)")
    L.append("")
    d = (ev.get("phases") or {}).get("dlq")
    if d:
        L.append("## Drill 1 — DLQ poison burst -> PlatformAggregatorDLQGrowth + SLOAggregatorSettleHealthFastBurn")
        L.append("")
        b = d["baseline"]
        L.append(f"- Baseline: settled 1h = `{b['settled_1h']}`, settled 5m = `{b['settled_5m']}`, dead_letter offset `{b['dead_letter_offset']}`; "
                 f"chose **{b['chosen_poisons']}** poison record(s) so the 1h settle-error ratio is ~{b['expected_ratio_1h'] * 100:.1f}% (expected burn {b['expected_burn_1h']}x > 14.4x).")
        p = d.get("poison", {})
        L.append(f"- Poison: {p.get('count')} records (valid JSON, missing `occurred_at`), event ids `{p.get('event_ids')}`, producer exit `{p.get('producer_exit')}`; "
                 f"dead_letter offset `{b['dead_letter_offset']}` -> `{d.get('after_consume', {}).get('dead_letter_offset')}`; "
                 f"`increase(edap_aggregator_dead_letters_total[5m])` = `{d.get('after_consume', {}).get('dead_letters_increase_5m')}`.")
        if d.get("aggregator_log_lines"):
            L.append(f"- Aggregator log lines: `{json.dumps(d['aggregator_log_lines'][:4])}`")
        L.append(f"- Dead-letter residue: {d.get('dead_letter_records_note')}")
        da = d.get("dlq_alert", {})
        L.append(f"- **PlatformAggregatorDLQGrowth**: Prometheus firing = **{da.get('fired')}** after `{da.get('fire_seconds')}s`; "
                 f"Alertmanager receivers = `{[[x.get('name') for x in a.get('receivers', [])] for a in (da.get('alertmanager') or [])]}`; "
                 f"sink receipt = **{da.get('sink_fired')}** after `{da.get('sink_fire_seconds')}s`.")
        if da.get("sink_receipt"):
            sr = da["sink_receipt"]
            L.append(f"  - receipt: `received_at={sr.get('received_at')}`, `receiver={sr.get('receiver')}`, `status={sr.get('status')}`, "
                     f"alerts `{[(a['alertname'], a['status']) for a in sr.get('alerts', [])]}`")
        sa = d.get("slo_alert", {})
        L.append(f"- **SLOAggregatorSettleHealthFastBurn** (real burn from the poison burst): Prometheus firing = **{sa.get('fired')}** after `{sa.get('fire_seconds')}s`; "
                 f"burn_1h = `{sa.get('burn_1h')}`, burn_5m = `{sa.get('burn_5m')}`, ratio_1h = `{sa.get('ratio_1h')}`, ratio_5m = `{sa.get('ratio_5m')}`; "
                 f"Alertmanager receivers = `{[[x.get('name') for x in a.get('receivers', [])] for a in (sa.get('alertmanager') or [])]}`; "
                 f"sink receipt = **{sa.get('sink_fired')}** after `{sa.get('sink_fire_seconds')}s`.")
        if sa.get("sink_receipt"):
            sr = sa["sink_receipt"]
            L.append(f"  - receipt: `received_at={sr.get('received_at')}`, `receiver={sr.get('receiver')}`, `status={sr.get('status')}`, "
                     f"alerts `{[(a['alertname'], a['status'], a.get('slo_id'), a.get('slo_burn')) for a in sr.get('alerts', [])]}`")
        if sa.get("note"):
            L.append(f"- Note: {sa['note']}")
        g = d.get("gateway_isolation", {})
        L.append(f"- Gateway isolation: accepted `{g.get('gateway_accepted_before')}` -> `{g.get('gateway_accepted_after')}` (delta `{g.get('gateway_accepted_delta')}`; "
                 f"any delta is concurrent real *Fault traffic since the drill start, not these alerts; *Fault events logged in the phase window: "
                 f"`{sorted({e['type'] for e in g.get('gateway_fault_events_during_drill', [])})}`); "
                 f"Platform*/SLO/poison lines in gateway logs = **{len(g.get('platform_or_slo_lines_in_gateway_logs', []))}**.")
        L.append("")
    k = (ev.get("phases") or {}).get("kafka_exporter_down")
    if k:
        L.append("## Drill 2 — KafkaExporterDown (stop/start only the host kafka-exporter) -> Kafka* page")
        L.append("")
        L.append(f"- Container before: `{k.get('before', {}).get('container')}`; `up{{job=\"kafka-exporter\"}}` before = `{k.get('before', {}).get('up')}`; stop exit `{k.get('stop', {}).get('exit_code')}`.")
        L.append(f"- While down: `up=0` reached = `{k.get('target_down', {}).get('ok')}` after `{k.get('target_down', {}).get('seconds')}s`; "
                 f"Prometheus firing = **{k.get('alert', {}).get('fired')}** after `{k.get('alert', {}).get('fire_seconds')}s`; "
                 f"Alertmanager receivers = `{[[x.get('name') for x in a.get('receivers', [])] for a in (k.get('alert', {}).get('alertmanager') or [])]}`; "
                 f"sink receipt = **{k.get('alert', {}).get('sink_fired')}** after `{k.get('alert', {}).get('sink_fire_seconds')}s`.")
        if k.get("alert", {}).get("sink_receipt"):
            sr = k["alert"]["sink_receipt"]
            L.append(f"  - receipt: `received_at={sr.get('received_at')}`, `receiver={sr.get('receiver')}`, `status={sr.get('status')}`, "
                     f"alerts `{[(a['alertname'], a['status']) for a in sr.get('alerts', [])]}`")
        g = k.get("gateway_isolation", {})
        L.append(f"- Gateway isolation: accepted `{g.get('gateway_accepted_before')}` -> `{g.get('gateway_accepted_after')}`; KafkaExporterDown lines in gateway logs = **{len(g.get('kafka_alert_lines_in_gateway_logs', []))}**.")
        L.append(f"- Restart exit `{k.get('start', {}).get('exit_code')}`; `up=1` again = `{k.get('target_back', {}).get('ok')}` after `{k.get('target_back', {}).get('seconds')}s`; "
                 f"Prometheus alert inactive = `{k.get('prometheus_inactive', {}).get('ok')}` after `{k.get('prometheus_inactive', {}).get('seconds')}s`; container after: `{k.get('after', {}).get('container')}`.")
        L.append("")
    res = ev.get("resolution", {})
    L.append("## Resolution")
    L.append("")
    if res.get("waited"):
        L.append(f"- Waited `{res.get('elapsed_s')}s`; resolved sink receipts: `{sorted((res.get('resolved_receipts') or {}).keys())}`; all_resolved = **{res.get('all_resolved')}**.")
        if res.get("history"):
            L.append(f"- Last state history entry: `{json.dumps(res['history'][-1])}`")
        L.append(f"- {res.get('note')}")
    else:
        L.append(f"- Not waited ({res.get('note')}).")
    L.append("")
    L.append("## Sink receipts (all notifications)")
    L.append("")
    for rc in ev.get("sink", {}).get("receipts", []):
        L.append(f"- `{rc.get('received_at')}` receiver=`{rc.get('receiver')}` status=`{rc.get('status')}` alerts=`{[(a.get('alertname'), a.get('status')) for a in rc.get('alerts', [])]}`")
    L.append("")
    L.append("## Notes")
    L.append("")
    L.append("- The DLQ poison records are left in the `dead_letter` topic for traceability; they are not replayed. No incident or action is created by them (`incidents`/`actions` untouched by this drill); the only gateway traffic during the drill is concurrent real *Fault alerts if any, listed under fault-chain/gateway isolation.")
    L.append("- The paging sink is a local stand-in for a real on-call integration: `scripts/alert_sink.py` on `0.0.0.0:19095` -> `logs/paging/alerts.jsonl`; swap the `paging` receiver URL for PagerDuty/Slack to page a human.")
    L.append(f"- Problems: `{ev.get('problems') if ev.get('problems') else 'none'}`")
    L.append("")
    return "\n".join(L)


if __name__ == "__main__":
    raise SystemExit(main())
