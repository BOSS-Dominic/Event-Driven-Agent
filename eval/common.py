"""Shared helpers for the EDAP evaluation harness (capture, replay, evaluate)."""
from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
EVAL_DIR = ROOT / "eval"
DATA_DIR = EVAL_DIR / "data"
COMPOSE_FILE = ROOT / "deploy" / "compose.yml"
PROM_URL = os.getenv("PROM_URL", "http://127.0.0.1:19090")
GATEWAY_URL = os.getenv("GATEWAY_URL", "http://127.0.0.1:18000")
FAULT_HTTP_URL = os.getenv("FAULT_HTTP_URL", "http://127.0.0.1:9105")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")

_LOCAL_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def load_env() -> None:
    try:
        from edap.env import load_env as load

        load()
    except Exception:
        pass
    os.environ.setdefault("NO_PROXY", "127.0.0.1,localhost")


def run(cmd: list[str], *, cwd: Path = ROOT, check: bool = False, timeout: int = 180) -> subprocess.CompletedProcess:
    result = subprocess.run(
        cmd,
        cwd=str(cwd),
        text=True,
        capture_output=True,
        timeout=timeout,
        encoding="utf-8",
        errors="replace",
    )
    if check and result.returncode != 0:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(cmd)}\n"
            f"stdout: {result.stdout[-1500:]}\nstderr: {result.stderr[-1500:]}"
        )
    return result


def kubectl(*args: str, check: bool = False, timeout: int = 180) -> subprocess.CompletedProcess:
    return run(["kubectl", *args], check=check, timeout=timeout)


def compose(*args: str, check: bool = False, timeout: int = 180) -> subprocess.CompletedProcess:
    return run(["docker", "compose", "-f", str(COMPOSE_FILE), *args], check=check, timeout=timeout)


def dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2)


def http_json(
    url: str,
    method: str = "GET",
    payload: Any | None = None,
    timeout: float = 20.0,
) -> Any:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with _LOCAL_OPENER.open(request, timeout=timeout) as response:
        body = response.read()
    return json.loads(body) if body else None


def gateway_post(payload: Any, timeout: float = 10.0) -> tuple[int, str]:
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"{GATEWAY_URL}/webhook",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with _LOCAL_OPENER.open(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def prom_query(expr: str) -> list[dict[str, Any]]:
    encoded = urllib.parse.quote(expr)
    data = http_json(f"{PROM_URL}/api/v1/query?query={encoded}")
    return data["data"]["result"]


def alerts() -> list[dict[str, Any]]:
    return http_json(f"{PROM_URL}/api/v1/alerts")["data"]["alerts"]


def firing_alert_names() -> dict[str, dict[str, Any]]:
    result: dict[str, dict[str, Any]] = {}
    for alert in alerts():
        if alert.get("state") != "firing":
            continue
        name = alert.get("labels", {}).get("alertname", "")
        if name:
            result[name] = alert
    return result


def wait_for_alert(name: str, timeout: float = 180.0, interval: float = 4.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for alert in alerts():
            if alert.get("labels", {}).get("alertname") == name and alert.get("state") == "firing":
                return alert
        time.sleep(interval)
    raise TimeoutError(f"alert {name} did not fire within {timeout:.0f}s")


def wait_for_alert_clear(
    names: list[str],
    timeout: float = 200.0,
    interval: float = 5.0,
    stable_seconds: float = 0.0,
) -> None:
    """Wait until all named alerts are not firing.

    ``stable_seconds`` additionally requires them to stay clear for that long.
    A rate-based alert (TTFT P95, HTTP 5xx ratio) can briefly clear and then
    re-fire from the same 1m rate window while the previous load is still in
    the window. If the next scenario is triggered during that flicker, its alert
    re-fires with no new Alertmanager notification (grouping / repeat_interval),
    so no raw event arrives. Requiring a sustained clear prevents that.
    """
    wanted = set(names)
    deadline = time.monotonic() + timeout
    clear_since: float | None = None
    while time.monotonic() < deadline:
        firing = firing_alert_names()
        remaining = sorted(wanted & set(firing))
        if not remaining:
            now = time.monotonic()
            if clear_since is None:
                clear_since = now
            if now - clear_since >= stable_seconds:
                return
        else:
            clear_since = None
        time.sleep(interval)
    raise TimeoutError(
        f"alerts still firing/not stable after {timeout:.0f}s: "
        f"{sorted(wanted & set(firing_alert_names()))}"
    )


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def load_scenarios() -> dict[str, Any]:
    return yaml.safe_load((ROOT / "scenarios" / "scenarios.yaml").read_text(encoding="utf-8"))


def scenario_by_id() -> dict[str, dict[str, Any]]:
    return {item["id"]: item for item in load_scenarios()["scenarios"]}


def alertmanager_webhook_from_raw(
    raw_event: dict[str, Any], *, starts_at: datetime | None = None
) -> dict[str, Any]:
    """Build a firing Alertmanager webhook payload from a real raw event.

    Used by the capture harness to simulate repeated notifications (same labels
    and fingerprint, fresh startsAt, hence a new deterministic event_id) through
    the real gateway path for the aggregation-on/off comparison.
    """
    payload = raw_event.get("payload", {})
    labels = dict(payload.get("labels", {}))
    annotations = dict(payload.get("annotations", {}))
    if starts_at is None:
        starts_at = parse_ts(payload.get("starts_at") or raw_event["occurred_at"]) + timedelta(seconds=1)
    return {
        "version": "4",
        "groupKey": payload.get("group_key", f"{{}}:{{{labels.get('alertname', '')}}}"),
        "truncatedAlerts": 0,
        "status": "firing",
        "receiver": payload.get("receiver", "webhook"),
        "groupLabels": {},
        "commonLabels": labels,
        "commonAnnotations": annotations,
        "externalURL": payload.get("external_url", ""),
        "alerts": [
            {
                "status": "firing",
                "labels": labels,
                "annotations": annotations,
                "startsAt": starts_at.isoformat().replace("+00:00", "Z"),
                "endsAt": "0001-01-01T00:00:00Z",
                "generatorURL": payload.get("generator_url", ""),
                "fingerprint": raw_event.get("fingerprint", ""),
            }
        ],
    }


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dumps(data) + "\n", encoding="utf-8")
