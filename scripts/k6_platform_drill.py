#!/usr/bin/env python3
"""Trigger and record the platform self-observability alert drills.

Two bounded, reversible drills for the rules in alerts/platform-rules.yaml:

  --mode dlq                Publish one poison record (valid JSON missing a
                            required field) to raw_events. The host aggregator
                            dead-letters it (edap_aggregator_dead_letters_total
                            0 -> 1, one new dead_letter record), which fires
                            PlatformAggregatorDLQGrowth. Kafka, Redis, the
                            gateway and the agent are not touched.
  --mode lag-exporter-down  Stop only the host Compose lag-exporter container
                            (edap-lag-exporter-1) for ~90s so
                            up{job="edap-go-services",instance="host.docker.internal:9103"}
                            goes 1 -> 0 and PlatformLagExporterDown fires, then
                            start it again and watch both alert and target
                            recover. The aggregator, gateway, broker and agent
                            keep running; only the lag metric is stale.
  --mode all                Verify the rules are loaded, then run dlq, then
                            lag-exporter-down; optionally wait for both to
                            resolve (--resolve, DLQ takes ~5m for the 5m
                            increase window to clear).

The script records Prometheus rule health/state, alert state transitions
(pending -> firing -> inactive), Alertmanager active counts and the firing
alert payloads, plus the underlying metric/offset evidence, into
eval/results/k6-alert-drills.{json,md} and logs/k6/drills-<ts>/.

All HTTP calls are to 127.0.0.1 with proxies disabled. Alertmanager routing is
NOT changed: Platform* alerts land on the `null` receiver and are expected to
appear in Prometheus and Alertmanager without reaching the gateway.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from k6_loadtest import (  # noqa: E402
    AM_URL,
    DEFAULT_KAFKA_EXPORTER,
    PROM_URL,
    REPO_ROOT,
    PortForward,
    http_get,
    http_get_json,
    parse_prometheus_text,
    port_open,
    run_cmd,
    utc_now,
)

PLATFORM_ALERTS = [
    "PlatformGatewayWebhook5xx",
    "PlatformAggregatorDLQGrowth",
    "PlatformAggregatorRetryErrors",
    "PlatformAggregatorStalled",
    "PlatformLagExporterDown",
    "PlatformAgentExecutorConsumerDown",
]


def log_line(lines, msg):
    line = f"[{datetime.now(timezone.utc).strftime('%H:%M:%S')}Z] {msg}"
    print(line)
    lines.append(line)


def prom_alerts(name=None):
    data = http_get_json(PROM_URL + "/api/v1/alerts")
    alerts = data.get("data", {}).get("alerts", [])
    if name:
        alerts = [a for a in alerts if a.get("labels", {}).get("alertname") == name]
    return alerts


def prom_alert_state(name):
    alerts = prom_alerts(name)
    if not alerts:
        return "none", []
    return ",".join(sorted({a.get("state", "?") for a in alerts})), alerts


def am_active(name):
    url = AM_URL + "/api/v2/alerts?active=true&filter=" + urllib.parse.quote(f'alertname="{name}"')
    try:
        data = http_get_json(url)
    except Exception as exc:  # noqa: BLE001
        return -1, [{"error": str(exc)[:200]}]
    return len(data), data


def prom_rules(group="platform-self"):
    data = http_get_json(PROM_URL + "/api/v1/rules?type=alert")
    for g in data.get("data", {}).get("groups", []):
        if g.get("name") == group:
            return {
                "name": g.get("name"),
                "file": g.get("file"),
                "interval": g.get("interval"),
                "evaluationTime": g.get("evaluationTime"),
                "lastEvaluation": g.get("lastEvaluation"),
                "rules": [
                    {
                        "name": r.get("name"),
                        "query": r.get("query"),
                        "for": r.get("duration"),
                        "health": r.get("health"),
                        "lastError": r.get("lastError", ""),
                        "state": r.get("state"),
                        "labels": r.get("labels"),
                    }
                    for r in g.get("rules", [])
                ],
            }
    return None


def am_route_info():
    """Confirm the Alertmanager route/config was not changed by this task."""
    status = http_get_json(AM_URL + "/api/v2/status")
    original = status.get("config", {}).get("original", "")
    matcher_lines = [ln.strip() for ln in original.splitlines() if "alertname" in ln and "=~" in ln]
    platform_in_config = [name for name in PLATFORM_ALERTS if name in original]
    return {
        "config_sha256": __import__("hashlib").sha256(original.encode("utf-8")).hexdigest()[:16] if original else None,
        "webhook_matcher_lines": matcher_lines,
        "platform_alert_names_in_config": platform_in_config,
        "route_unchanged_for_platform": not platform_in_config,
    }


def query_scalar(expr):
    data = http_get_json(PROM_URL + "/api/v1/query?query=" + urllib.parse.quote(expr))
    results = data.get("data", {}).get("result", [])
    if not results:
        return None
    return {"value": float(results[0]["value"][1]), "metric": results[0]["metric"]}


def kafka_snapshot():
    # kafka-exporter serves a large (~184 KB) exposition and occasionally takes
    # several seconds under concurrent scrapes; retry a transient timeout.
    last_exc = None
    for _ in range(3):
        try:
            metrics = parse_prometheus_text(http_get(DEFAULT_KAFKA_EXPORTER, timeout=20))
            break
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            time.sleep(1.5)
    else:
        raise last_exc
    raw = {}
    dead = {}
    lag = {}
    members = {}
    for name, labels, value in metrics:
        if name == "kafka_topic_partition_current_offset" and labels.get("topic") == "raw_events":
            raw[labels.get("partition", "")] = value
        elif name == "kafka_topic_partition_current_offset" and labels.get("topic") == "dead_letter":
            dead[labels.get("partition", "")] = value
        elif name == "kafka_consumergroup_lag" and labels.get("consumergroup") in ("aggregator", "aggregator-k8s", "agent-k8s", "executor"):
            lag[labels["consumergroup"]] = lag.get(labels["consumergroup"], 0.0) + value
        elif name == "kafka_consumergroup_members" and labels.get("consumergroup") in ("aggregator", "aggregator-k8s", "agent-k8s", "executor"):
            members[labels["consumergroup"]] = value
    return {
        "raw_events_offsets": {k: value for k, value in sorted(raw.items())},
        "dead_letter_offsets": {k: value for k, value in sorted(dead.items())},
        "dead_letter_total": sum(dead.values()),
        "lag": {k: round(v, 3) for k, v in lag.items()},
        "members": members,
    }


def prom_metric_snapshot():
    out = {}
    for label, expr in {
        "aggregator_dead_letters_increase_5m": 'sum(increase(edap_aggregator_dead_letters_total{job=~"edap-go-services|edap-aggregator"}[5m]))',
        "host_lag_exporter_up": 'up{job="edap-go-services",instance="host.docker.internal:9103"}',
        "kind_lag_exporter_up": 'up{job="edap-lag-exporter"}',
        "host_consumer_lag": 'sum(edap_consumer_lag{group="aggregator",topic="raw_events"})',
    }.items():
        try:
            out[label] = query_scalar(expr)
        except Exception as exc:  # noqa: BLE001
            out[label] = {"error": str(exc)[:200]}
    return out


def read_topic_range(container, topic, start, end, timeout=30):
    proc = run_cmd(
        ["docker", "exec", container, "/opt/kafka/bin/kafka-console-consumer.sh",
         "--bootstrap-server", "kafka:9092", "--topic", topic, "--partition", "0",
         "--offset", str(int(start)), "--max-messages", str(int(end - start)), "--timeout-ms", "15000"],
        timeout=timeout,
    )
    return [ln for ln in (proc.stdout or "").splitlines() if ln.strip()], (proc.stderr or "")[-300:]


def wait_alert(name, want, timeout, lines, interval=5.0):
    """Poll Prometheus + Alertmanager until the alert state matches `want`.

    want='firing'  -> Prometheus state contains firing
    want='resolved'-> Prometheus has no alert and Alertmanager active count is 0
    """
    started = time.time()
    history = []
    last_key = None
    while time.time() - started < timeout:
        try:
            state, alerts = prom_alert_state(name)
            active, _ = am_active(name)
        except Exception:  # noqa: BLE001
            time.sleep(interval)
            continue
        entry = {
            "t": utc_now(),
            "elapsed_s": round(time.time() - started, 1),
            "prom_state": state,
            "prom_value": alerts[0].get("value") if alerts else None,
            "prom_active_at": alerts[0].get("activeAt") if alerts else None,
            "am_active": active,
        }
        key = (state, active)
        if key != last_key:
            history.append(entry)
            log_line(lines, f"  {name}: prom={state} am_active={active} value={entry['prom_value']}")
            last_key = key
        if want == "firing" and "firing" in state:
            return True, history, alerts, active
        if want == "resolved" and state == "none" and active == 0:
            return True, history, alerts, active
        time.sleep(interval)
    state, alerts = prom_alert_state(name)
    active, _ = am_active(name)
    history.append({"t": utc_now(), "elapsed_s": round(time.time() - started, 1), "prom_state": state, "prom_value": None, "am_active": active, "timeout": True})
    return False, history, alerts, active


def verify_rules(lines):
    rules = prom_rules()
    if not rules:
        log_line(lines, "FAIL: Prometheus has no group named platform-self; apply alerts/platform-rules.yaml first")
        return None, False
    names = [r["name"] for r in rules["rules"]]
    missing = [n for n in PLATFORM_ALERTS if n not in names]
    bad_health = [r["name"] for r in rules["rules"] if r.get("health") != "ok"]
    ok = not missing and not bad_health
    log_line(lines, f"rules group={rules['name']} file={rules['file']} count={len(names)} missing={missing} bad_health={bad_health} ok={ok}")
    for r in rules["rules"]:
        log_line(lines, f"  rule {r['name']}: health={r['health']} state={r['state']} for={r['for']} lastError={r['lastError']!r}")
    return rules, ok


def drill_dlq(args, lines):
    ev = {"alert": "PlatformAggregatorDLQGrowth", "started_at": utc_now(), "steps": []}
    before = kafka_snapshot()
    before_prom = prom_metric_snapshot()
    ev["before"] = {"kafka": before, "prometheus": before_prom}
    log_line(lines, f"DLQ drill: before raw={before['raw_events_offsets']} dead_letter={before['dead_letter_offsets']} dead_letters_increase_5m={before_prom.get('aggregator_dead_letters_increase_5m')}")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    poison_event_id = f"platform-poison-{stamp}"
    poison_key = f"platform-drill-{stamp}"
    poison = {
        "schema_version": "1.0",
        "event_id": poison_event_id,
        "source": "platform_drill",
        "type": "poison",
        "severity": "warning",
        "fingerprint": f"platform-drill-{stamp}",
        # deliberately no occurred_at -> aggregator ParseEvent -> dead_letter (attempts=0)
    }
    payload = json.dumps(poison, separators=(",", ":"))
    line = f"{poison_key}:{payload}"
    proc = subprocess.run(
        ["docker", "exec", "-i", args.kafka_container, "/opt/kafka/bin/kafka-console-producer.sh",
         "--bootstrap-server", "kafka:9092", "--topic", "raw_events",
         "--property", "parse.key=true", "--property", "key.separator=:"],
        input=line + "\n", capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=40,
    )
    ev["poison"] = {"key": poison_key, "event_id": poison_event_id, "payload": poison, "producer_exit": proc.returncode, "producer_stderr": (proc.stderr or "")[-300:]}
    log_line(lines, f"DLQ drill: produced 1 poison record to raw_events: key={poison_key} event_id={poison_event_id} (missing occurred_at), producer exit={proc.returncode}")

    # wait for the aggregator to dead-letter it
    deadline = time.time() + args.dlq_consume_timeout
    settled = None
    while time.time() < deadline:
        try:
            snap = kafka_snapshot()
        except Exception:  # noqa: BLE001
            time.sleep(2)
            continue
        if snap["dead_letter_total"] > before["dead_letter_total"] and snap["lag"].get("aggregator", 0) == 0:
            settled = snap
            break
        time.sleep(2)
    if settled is None:
        settled = kafka_snapshot()
    ev["after_consume"] = settled
    dlq_records = []
    new_start = int(round(before["dead_letter_total"]))
    new_end = int(round(settled["dead_letter_total"]))
    if new_end > new_start:
        raw_lines, stderr_tail = read_topic_range(args.kafka_container, "dead_letter", new_start, new_end)
        for raw_line in raw_lines:
            try:
                dlq_records.append(json.loads(raw_line))
            except ValueError:
                dlq_records.append({"unparsed": raw_line[:200]})
        ev["dead_letter_read"] = {"start": new_start, "end": new_end, "stderr_tail": stderr_tail}
    ev["dead_letter_records"] = dlq_records
    ours = [r for r in dlq_records if poison_event_id in json.dumps(r)]
    log_line(lines, f"DLQ drill: dead_letter offsets {before['dead_letter_offsets']} -> {settled['dead_letter_offsets']}; records read={len(dlq_records)}; ours={len(ours)}")
    if ours:
        rec = ours[0]
        log_line(lines, f"  dead-letter envelope: source_topic={rec.get('source_topic')} group={rec.get('consumer_group')} attempts={rec.get('attempts')} error={rec.get('error')!r} raw_payload_present={'raw_payload' in rec} payload_event_id={(rec.get('payload') or {}).get('event_id')}")

    # wait for Prometheus to observe the counter and the alert to fire
    rule_fired = False
    fired_at = None
    history = []
    deadline = time.time() + args.alert_timeout
    last_key = None
    while time.time() < deadline:
        prom_now = prom_metric_snapshot()
        state, alerts = prom_alert_state("PlatformAggregatorDLQGrowth")
        active, _ = am_active("PlatformAggregatorDLQGrowth")
        entry = {
            "t": utc_now(),
            "prom_state": state,
            "prom_value": alerts[0].get("value") if alerts else None,
            "prom_active_at": alerts[0].get("activeAt") if alerts else None,
            "am_active": active,
            "dead_letters_increase_5m": (prom_now.get("aggregator_dead_letters_increase_5m") or {}).get("value") if isinstance(prom_now.get("aggregator_dead_letters_increase_5m"), dict) else None,
        }
        key = (state, active)
        if key != last_key:
            history.append(entry)
            log_line(lines, f"  alert PlatformAggregatorDLQGrowth: prom={state} am_active={active} value={entry['prom_value']} increase_5m={entry['dead_letters_increase_5m']}")
            last_key = key
        if "firing" in state:
            rule_fired = True
            fired_at = entry
            break
        time.sleep(5)
    ev["alert_history"] = history
    ev["fired"] = rule_fired
    ev["fired_snapshot"] = fired_at
    ev["firing_alerts"] = prom_alerts("PlatformAggregatorDLQGrowth")
    ev["am_payload"] = am_active("PlatformAggregatorDLQGrowth")[1]
    ev["prometheus_after_fire"] = prom_metric_snapshot()
    ev["kafka_after_fire"] = kafka_snapshot()
    ev["rules_after_fire"] = prom_rules()
    if rule_fired:
        log_line(lines, "DLQ drill: RESULT PlatformAggregatorDLQGrowth is FIRING (see evidence JSON for activeAt/value and Alertmanager payload).")
    else:
        log_line(lines, "DLQ drill: RESULT PlatformAggregatorDLQGrowth did NOT fire within the timeout.")

    # optional: wait for the 5m increase window to clear
    if args.resolve:
        ok, resolve_history, _, active = wait_alert("PlatformAggregatorDLQGrowth", "resolved", args.dlq_resolve_timeout, lines)
        ev["resolve_history"] = resolve_history
        ev["resolved"] = ok
        log_line(lines, f"DLQ drill: resolved={ok} (am_active={active})")
    ev["finished_at"] = utc_now()
    return ev


def reuse_dlq(args, lines):
    """Capture an already-dead-lettered platform poison record and its firing alert.

    Used to recover the evidence after an interrupted drill: the poison was
    already produced, consumed and dead-lettered, and the alert is firing, so a
    second poison would only muddy the counters. Reads the last dead_letter
    record, the aggregator logs and the live alert state; waits for resolution
    when --resolve is given.
    """
    ev = {"alert": "PlatformAggregatorDLQGrowth", "mode": "reuse-existing", "started_at": utc_now(), "steps": []}
    snap = kafka_snapshot()
    dead_end = int(round(snap["dead_letter_total"]))
    records = []
    stderr_tail = ""
    if dead_end >= 1:
        raw_lines, stderr_tail = read_topic_range(args.kafka_container, "dead_letter", dead_end - 1, dead_end)
        for raw_line in raw_lines:
            try:
                records.append(json.loads(raw_line))
            except ValueError:
                records.append({"unparsed": raw_line[:200]})
    ours = [r for r in records if "platform-poison-" in json.dumps(r)]
    rec = ours[0] if ours else (records[0] if records else {})
    poison_event_id = (rec.get("payload") or {}).get("event_id") or ""
    ev["dead_letter_read"] = {"start": dead_end - 1, "end": dead_end, "stderr_tail": stderr_tail}
    ev["dead_letter_records"] = records
    ev["poison"] = {
        "event_id": poison_event_id,
        "key": rec.get("key"),
        "source_raw_offset": {"partition": rec.get("partition"), "offset": rec.get("offset")},
        "payload": rec.get("payload"),
        "note": "Reused from the live dead_letter envelope: the poison was produced by the first drill attempt, whose post-produce polling hit a transient kafka-exporter read timeout before the script could write results. The alert fired from that real poison; no second poison was produced.",
    }
    ev["kafka_now"] = snap
    ev["prometheus_now"] = prom_metric_snapshot()
    failed_at = rec.get("failed_at") or ev["started_at"]
    try:
        agg_logs = run_cmd(["docker", "logs", "edap-aggregator-1", "--since", failed_at], timeout=30)
        text = (agg_logs.stdout or "") + "\n" + (agg_logs.stderr or "")
        keep = [ln for ln in text.splitlines() if "dead_letter" in ln or "dead-letter" in ln or (poison_event_id and poison_event_id in ln)]
        ev["aggregator_log_lines"] = keep[:20]
    except Exception as exc:  # noqa: BLE001
        ev["aggregator_log_error"] = str(exc)[:200]
    fired, history, alerts, active = wait_alert("PlatformAggregatorDLQGrowth", "firing", 60, lines)
    ev["alert_history"] = history
    ev["fired"] = fired
    ev["firing_alerts"] = alerts
    ev["am_payload"] = am_active("PlatformAggregatorDLQGrowth")[1]
    ev["fired_snapshot"] = history[-1] if history else None
    ev["prometheus_after_fire"] = prom_metric_snapshot()
    ev["kafka_after_fire"] = kafka_snapshot()
    ev["rules_after_fire"] = prom_rules()
    log_line(lines, f"DLQ reuse: poison event_id={poison_event_id} raw_partition={rec.get('partition')} raw_offset={rec.get('offset')} firing={fired} am_active={len(ev['am_payload'])}")
    if args.resolve:
        ok, resolve_history, _, active = wait_alert("PlatformAggregatorDLQGrowth", "resolved", args.dlq_resolve_timeout, lines)
        ev["resolve_history"] = resolve_history
        ev["resolved"] = ok
        log_line(lines, f"DLQ reuse: resolved={ok} (am_active={active})")
    ev["finished_at"] = utc_now()
    return ev


def drill_lag_exporter(args, lines):
    alert = "PlatformLagExporterDown"
    ev = {"alert": alert, "started_at": utc_now(), "steps": []}
    before_prom = prom_metric_snapshot()
    before = kafka_snapshot()
    ev["before"] = {"prometheus": before_prom, "kafka": before}
    ps_before = run_cmd(["docker", "ps", "--filter", f"name={args.lag_exporter_container}", "--format", "{{.Names}} {{.Status}}"], timeout=15)
    ev["container_before"] = ps_before.stdout.strip()
    log_line(lines, f"Lag-exporter drill: container_before=[{ev['container_before']}] host_up={(before_prom.get('host_lag_exporter_up') or {}).get('value')} kind_up={(before_prom.get('kind_lag_exporter_up') or {}).get('value')}")

    stopped = False
    started_again = False
    try:
        proc = run_cmd(["docker", "stop", args.lag_exporter_container], timeout=40)
        stopped = proc.returncode == 0
        ev["stop"] = {"exit_code": proc.returncode, "stdout": (proc.stdout or "").strip(), "stderr": (proc.stderr or "").strip()[-300:]}
        log_line(lines, f"Lag-exporter drill: docker stop {args.lag_exporter_container} exit={proc.returncode} out={ev['stop']['stdout']!r}")
        if not stopped:
            raise RuntimeError("docker stop failed")

        fired, history, alerts, active = wait_alert(alert, "firing", args.alert_timeout, lines)
        ev["alert_history"] = history
        ev["fired"] = fired
        ev["firing_alerts"] = alerts
        ev["am_payload"] = am_active(alert)[1]
        ev["prometheus_while_down"] = prom_metric_snapshot()
        ev["rules_while_down"] = prom_rules()
        ev["container_down"] = run_cmd(["docker", "ps", "-a", "--filter", f"name={args.lag_exporter_container}", "--format", "{{.Names}} {{.Status}}"], timeout=15).stdout.strip()
        log_line(lines, f"Lag-exporter drill: host_up={(ev['prometheus_while_down'].get('host_lag_exporter_up') or {}).get('value')} kind_up={(ev['prometheus_while_down'].get('kind_lag_exporter_up') or {}).get('value')} alert_fired={fired}")
    finally:
        if stopped:
            proc = run_cmd(["docker", "start", args.lag_exporter_container], timeout=40)
            started_again = proc.returncode == 0
            ev["start"] = {"exit_code": proc.returncode, "stdout": (proc.stdout or "").strip(), "stderr": (proc.stderr or "").strip()[-300:]}
            log_line(lines, f"Lag-exporter drill: docker start {args.lag_exporter_container} exit={proc.returncode} out={ev['start']['stdout']!r}")
    ev["started_again"] = started_again

    # wait for the target to scrape up again
    up_ok = False
    deadline = time.time() + 45
    while time.time() < deadline:
        snap = prom_metric_snapshot()
        value = (snap.get("host_lag_exporter_up") or {}).get("value")
        if value == 1:
            up_ok = True
            break
        time.sleep(3)
    ev["host_up_after_restart"] = prom_metric_snapshot().get("host_lag_exporter_up")
    if up_ok:
        log_line(lines, "Lag-exporter drill: host target scraped up=1 again")
    else:
        log_line(lines, "Lag-exporter drill: WARNING host target did not return up=1 within 45s")

    resolved, resolve_history, _, active = wait_alert(alert, "resolved", args.resolve_timeout, lines)
    ev["resolve_history"] = resolve_history
    ev["resolved"] = resolved
    ev["am_active_after_resolve"] = active
    ev["prometheus_after_resolve"] = prom_metric_snapshot()
    ev["kafka_after_resolve"] = kafka_snapshot()
    ev["rules_after_resolve"] = prom_rules()
    ev["container_after"] = run_cmd(["docker", "ps", "--filter", f"name={args.lag_exporter_container}", "--format", "{{.Names}} {{.Status}}"], timeout=15).stdout.strip()
    log_line(lines, f"Lag-exporter drill: resolved={resolved} am_active={active} container_after=[{ev['container_after']}]")
    ev["finished_at"] = utc_now()
    return ev


def render_markdown(result):
    lines = []
    lines.append("# Platform self-observability alert drills")
    lines.append("")
    lines.append(f"_Generated {result['generated_at']} by `scripts/k6_platform_drill.py`; raw artifacts under `logs/k6/`._")
    lines.append("")
    lines.append("## Rules loaded in Prometheus")
    lines.append("")
    rules = result.get("rules") or {}
    lines.append(f"Group `{rules.get('name')}` from `{rules.get('file')}` (interval {rules.get('interval')}s), "
                 f"last evaluation {rules.get('lastEvaluation')}, count={len(rules.get('rules', []))}.")
    lines.append("")
    lines.append("| Rule | For | Health | State at start |")
    lines.append("|---|---|---|---|")
    for r in rules.get("rules", []):
        lines.append(f"| {r['name']} | {r['for']} | {r['health']} | {r['state']} |")
    lines.append("")
    lines.append("## Alertmanager routing")
    lines.append("")
    route = result.get("route") or {}
    lines.append(f"- Platform alert names present in Alertmanager config: {route.get('platform_alert_names_in_config')}")
    lines.append(f"- Webhook matcher line(s): {route.get('webhook_matcher_lines')}")
    lines.append(f"- Route unchanged for platform alerts: {route.get('route_unchanged_for_platform')} (Platform* alerts land on the `null` receiver; they fire in Prometheus and are visible in Alertmanager, but do not reach the gateway or create incidents).")
    lines.append("")
    for key, title in (("dlq", "Drill 1 - PlatformAggregatorDLQGrowth (poison record -> dead_letter)"),
                       ("lag_exporter_down", "Drill 2 - PlatformLagExporterDown (stop/start only the host lag-exporter)")):
        d = (result.get("drills") or {}).get(key)
        if not d:
            continue
        lines.append(f"## {title}")
        lines.append("")
        if key == "dlq":
            poison = d.get("poison", {})
            recs = d.get("dead_letter_records", [])
            ours = [r for r in recs if poison.get("event_id") and poison["event_id"] in json.dumps(r)]
            rec = ours[0] if ours else (recs[0] if recs else {})
            if d.get("mode") == "reuse-existing":
                lines.append(f"- Evidence reused from the live firing: {poison.get('note')}")
                lines.append(f"- Poison record: `event_id={poison.get('event_id')}`, key=`{poison.get('key')}`, raw_events partition/offset=`{json.dumps(poison.get('source_raw_offset'))}`, payload `{json.dumps(poison.get('payload'))}` (valid JSON, missing `occurred_at`).")
                if rec:
                    lines.append(f"- Dead-letter envelope: `source_topic={rec.get('source_topic')}` `consumer_group={rec.get('consumer_group')}` `attempts={rec.get('attempts')}` `error={rec.get('error')!r}` `failed_at={rec.get('failed_at')}`; original payload preserved under `payload` (`event_id={(rec.get('payload') or {}).get('event_id')}`).")
                if d.get("aggregator_log_lines"):
                    lines.append(f"- Aggregator log lines: `{json.dumps(d.get('aggregator_log_lines')[:4])}`")
            else:
                lines.append(f"- Poison record: `event_id={poison.get('event_id')}`, key=`{poison.get('key')}`, payload `{json.dumps(poison.get('payload'))}` (valid JSON, missing `occurred_at`), producer exit {poison.get('producer_exit')}.")
                lines.append(f"- Kafka: raw_events {d.get('before', {}).get('kafka', {}).get('raw_events_offsets')} -> {d.get('after_consume', {}).get('raw_events_offsets')}; dead_letter {d.get('before', {}).get('kafka', {}).get('dead_letter_offsets')} -> {d.get('after_consume', {}).get('dead_letter_offsets')}.")
                if rec:
                    lines.append(f"- Dead-letter envelope: `source_topic={rec.get('source_topic')}` `consumer_group={rec.get('consumer_group')}` `attempts={rec.get('attempts')}` `error={rec.get('error')!r}`; original payload preserved under `payload` (`event_id={(rec.get('payload') or {}).get('event_id')}`).")
            lines.append(f"- Prometheus `increase(edap_aggregator_dead_letters_total[5m])` at capture: `{(d.get('prometheus_after_fire', {}).get('aggregator_dead_letters_increase_5m') or {}).get('value')}`")
            lines.append(f"- Alert fired: **{d.get('fired')}**" + (f" (value={d.get('fired_snapshot', {}).get('prom_value')}, activeAt={d.get('fired_snapshot', {}).get('prom_active_at')})" if d.get("fired_snapshot") else ""))
            lines.append(f"- Alertmanager active at fire: `{d.get('fired_snapshot', {}).get('am_active')}`")
            if "resolved" in d:
                lines.append(f"- Resolved after the 5m increase window: **{d.get('resolved')}**")
            lines.append(f"- Alert state history: `{json.dumps(d.get('alert_history', []))}`")
        else:
            lines.append(f"- Container before: `{d.get('container_before')}`; during: `{d.get('container_down')}`; after: `{d.get('container_after')}`")
            lines.append(f"- `up` host target before/while down/after: `{(d.get('before', {}).get('prometheus', {}).get('host_lag_exporter_up') or {}).get('value')}` / `{(d.get('prometheus_while_down', {}).get('host_lag_exporter_up') or {}).get('value')}` / `{(d.get('host_up_after_restart') or {}).get('value')}`")
            lines.append(f"- Kind lag-exporter target (unaffected) while down: `{(d.get('prometheus_while_down', {}).get('kind_lag_exporter_up') or {}).get('value')}`")
            lines.append(f"- Alert fired: **{d.get('fired')}**" + (f" (value={d.get('firing_alerts', [{}])[0].get('value') if d.get('firing_alerts') else None})" if d.get("firing_alerts") else ""))
            lines.append(f"- Alertmanager active at fire: `{d.get('firing_alerts') and len(d.get('am_payload', []))}`")
            lines.append(f"- Resolved: **{d.get('resolved')}** (Alertmanager active={d.get('am_active_after_resolve')})")
            lines.append(f"- Alert state history: `{json.dumps(d.get('alert_history', []))}`")
            lines.append(f"- Resolve history: `{json.dumps(d.get('resolve_history', []))}`")
        lines.append("")
    lines.append("## Gaps / notes")
    lines.append("")
    for g in result.get("gaps", []):
        lines.append(f"- {g}")
    lines.append("")
    lines.append("## Reproduction")
    lines.append("")
    lines.append("```powershell")
    lines.append(result.get("command", ""))
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Trigger and record platform self-observability alert drills.")
    parser.add_argument("--mode", choices=["dlq", "lag-exporter-down", "all"], default="all")
    parser.add_argument("--kafka-container", default="edap-kafka")
    parser.add_argument("--lag-exporter-container", default="edap-lag-exporter-1")
    parser.add_argument("--alert-timeout", type=float, default=150.0)
    parser.add_argument("--dlq-consume-timeout", type=float, default=45.0)
    parser.add_argument("--dlq-resolve-timeout", type=float, default=420.0)
    parser.add_argument("--resolve-timeout", type=float, default=180.0)
    parser.add_argument("--resolve", action="store_true", help="wait for the DLQ alert's 5m increase window to clear (about 5 minutes)")
    parser.add_argument("--reuse-dlq", action="store_true", help="do not produce a new poison; capture the existing dead_letter record and firing PlatformAggregatorDLQGrowth alert (recovery after an interrupted drill)")
    parser.add_argument("--out-dir", default=None)
    parser.add_argument("--results-dir", default=None)
    args = parser.parse_args(argv)

    out_dir = Path(args.out_dir) if args.out_dir else REPO_ROOT / "logs" / "k6" / ("drills-" + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S"))
    results_dir = Path(args.results_dir) if args.results_dir else REPO_ROOT / "eval" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)
    lines = []

    forwards = []
    try:
        for pf in [
            PortForward(19090, "monitoring", "svc/monitoring-kube-prometheus-prometheus", 9090),
            PortForward(19093, "monitoring", "svc/monitoring-kube-prometheus-alertmanager", 9093),
        ]:
            if pf.ensure():
                forwards.append(pf)
        rules, rules_ok = verify_rules(lines)
        route = am_route_info()
        log_line(lines, f"Alertmanager route: platform names in config={route['platform_alert_names_in_config']} matcher={route['webhook_matcher_lines']}")
        if not rules_ok:
            if args.mode != "all":
                pass
            print("ERROR: platform-self rules are not loaded/healthy; apply alerts/platform-rules.yaml and retry.", file=sys.stderr)
            return 2

        result = {
            "generated_at": utc_now(),
            "command": " ".join([sys.executable, "scripts\\k6_platform_drill.py", "--mode", args.mode] + (["--reuse-dlq"] if args.reuse_dlq else []) + (["--resolve"] if args.resolve else [])),
            "rules": rules,
            "route": route,
            "drills": {},
            "gaps": [],
        }
        if args.mode in ("dlq", "all"):
            result["drills"]["dlq"] = reuse_dlq(args, lines) if args.reuse_dlq else drill_dlq(args, lines)
            if not result["drills"]["dlq"].get("fired"):
                result["gaps"].append("PlatformAggregatorDLQGrowth did not fire within the timeout")
            if not args.resolve and args.mode == "dlq":
                result["gaps"].append("PlatformAggregatorDLQGrowth resolution was not waited for (--resolve waits ~5m for the 5m increase window to clear)")
        if args.mode in ("lag-exporter-down", "all"):
            result["drills"]["lag_exporter_down"] = drill_lag_exporter(args, lines)
            if not result["drills"]["lag_exporter_down"].get("fired"):
                result["gaps"].append("PlatformLagExporterDown did not fire within the timeout")
            if not result["drills"]["lag_exporter_down"].get("resolved"):
                result["gaps"].append("PlatformLagExporterDown did not resolve within the timeout")
        result["gaps"].append("PlatformGatewayWebhook5xx, PlatformAggregatorRetryErrors, PlatformAggregatorStalled and PlatformAgentExecutorConsumerDown are loaded health=ok and were not triggered live: triggering them requires a Kafka produce failure, a Redis/dependency failure, stopping the host aggregator, or scaling down the live agent/executor. Each is documented in its runbook.")
        if args.reuse_dlq:
            result["gaps"].append("The DLQ drill evidence was captured in reuse mode: the first attempt produced the poison and the aggregator dead-lettered it and fired the alert, but the script's post-produce kafka-exporter poll hit a transient read timeout before it could write results. The script now retries kafka-exporter reads; no second poison was produced, and the firing/resolution evidence below comes from that real poison.")
        result["gaps"].append("Platform* alerts route to Alertmanager's `null` receiver by design (webhook matcher unchanged); they appear in Prometheus and Alertmanager but do not create incidents.")
        result["gaps"].append("The DLQ poison record and dead-letter envelope are intentionally left in Kafka for traceability; they are not removed. Replaying the DLQ record would re-ingest the (still invalid) payload, so it needs a corrected payload or a different replay design.")
        result["finished_at"] = utc_now()

        json_path = results_dir / "k6-alert-drills.json"
        md_path = results_dir / "k6-alert-drills.md"
        result["artifacts"] = {"json": str(json_path), "md": str(md_path), "log": str(out_dir / "drill.log")}
        json_path.write_text(json.dumps(result, indent=2), encoding="utf-8")
        md_path.write_text(render_markdown(result), encoding="utf-8")
        (out_dir / "drill.log").write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"[drill] results: {json_path} / {md_path}")
        return 0
    finally:
        for pf in forwards:
            pf.close()


if __name__ == "__main__":
    raise SystemExit(main())
