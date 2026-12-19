"""Correlator grouping/window/commit tests (pure, no Kafka needed)."""
from __future__ import annotations

from typing import Any

from edap.correlator import (
    Correlator,
    infer_deployment_from_pod,
    infer_workload,
    max_severity,
)


def incident(
    incident_id: str,
    *,
    alertname: str = "KubePodPendingFault",
    incident_type: str = "pod_pending",
    pod: str = "pending-cpu-dbb65f567-hm7q6",
    namespace: str = "faults",
    severity: str = "warning",
    event_id: str | None = None,
    first_seen: str = "2026-12-19T14:00:00Z",
    window_start: str = "2026-12-19T14:00:00Z",
    window_end: str = "2026-12-19T14:05:00Z",
    alertname_label: bool = True,
) -> dict[str, Any]:
    labels: dict[str, str] = {"severity": severity}
    if alertname_label:
        labels["alertname"] = alertname
    if namespace:
        labels["namespace"] = namespace
    if pod:
        labels["pod"] = pod
        labels["container"] = "app"
    event_id = event_id or f"ev-{incident_id}"
    return {
        "schema_version": "1.0",
        "incident_id": incident_id,
        "type": incident_type,
        "severity": severity,
        "fingerprint": f"alertname={alertname};pod={pod}",
        "source": "alertmanager",
        "window_start": window_start,
        "window_end": window_end,
        "window_seconds": 300,
        "event_count": 1,
        "first_seen": first_seen,
        "last_seen": first_seen,
        "created_at": first_seen,
        "event": {
            "schema_version": "1.0",
            "event_id": event_id,
            "source": "alertmanager",
            "type": incident_type,
            "severity": severity,
            "fingerprint": f"alertname={alertname};pod={pod}",
            "occurred_at": first_seen,
            "trace_id": event_id,
            "payload": {
                "alertname": alertname,
                "labels": labels,
                "annotations": {
                    "summary": f"{alertname} for {pod}",
                    "description": f"namespace={namespace} pod={pod}",
                },
            },
        },
    }


def test_infer_deployment_from_pod():
    assert infer_deployment_from_pod("pending-cpu-dbb65f567-hm7q6") == "pending-cpu"
    assert infer_deployment_from_pod("pending-cpu-other-7f9c8d6b5-abcde") == "pending-cpu-other"
    assert infer_deployment_from_pod("vllm-6b9d7c5f4d-x2k9p") == "vllm"
    assert infer_deployment_from_pod("pending-cpu") == "pending-cpu"
    assert infer_deployment_from_pod("") == ""


def test_workload_key_is_namespace_plus_deployment_from_pod():
    a = infer_workload(incident("i1", pod="pending-cpu-dbb65f567-hm7q6"))
    b = infer_workload(incident("i2", pod="pending-cpu-7c9d8f6b5-other", alertname="KubePodCrashLoopFault"))
    assert a["key"] == "faults/deployment/pending-cpu"
    assert b["key"] == a["key"]  # same Deployment, different alertname/pod
    c = infer_workload(incident("i3", pod="pending-cpu-other-7f9c8d6b5-abcde"))
    assert c["key"] == "faults/deployment/pending-cpu-other"
    d = infer_workload(incident("i4", pod="pending-cpu-dbb65f567-hm7q6", namespace="other"))
    assert d["key"] == "other/deployment/pending-cpu"


def test_workload_key_pvc_and_fallback():
    pvc_incident = incident(
        "pvc-1",
        alertname="KubePVCPendingFault",
        incident_type="pvc_pending",
        pod="",
    )
    pvc_incident["event"]["payload"]["labels"]["persistentvolumeclaim"] = "pvc-pending-no-class"
    pvc = infer_workload(pvc_incident)
    assert pvc["key"] == "faults/pvc/pvc-pending-no-class"

    fallback = incident(
        "lag-1",
        alertname="KubeKafkaConsumerLagFault",
        incident_type="consumer_lag",
        pod="",
        namespace="",
    )
    lag = infer_workload(fallback)
    assert lag["key"] == "unknown/alert/KubeKafkaConsumerLagFault"

    fallback_ns = incident(
        "http-1",
        alertname="KubeHTTP5xxFault",
        incident_type="http_5xx",
        pod="",
        namespace="faults",
    )
    assert infer_workload(fallback_ns)["key"] == "faults/alert/KubeHTTP5xxFault"


def test_deployment_label_wins_over_pod_name():
    inc = incident("i1", pod="some-pod")
    inc["event"]["payload"]["labels"]["deployment"] = "pending-cpu"
    assert infer_workload(inc)["key"] == "faults/deployment/pending-cpu"


def test_max_severity():
    assert max_severity(["info", "warning", "warning"]) == "warning"
    assert max_severity(["warning", "critical", "info"]) == "critical"
    assert max_severity([]) == "info"


def test_three_alerts_for_same_workload_become_one_correlated_incident():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "2026-12-19T14:02:00.000Z")
    alerts = [
        incident(
            "inc-pending",
            alertname="KubePodPendingFault",
            incident_type="pod_pending",
            first_seen="2026-12-19T14:00:00Z",
        ),
        incident(
            "inc-crash",
            alertname="KubePodCrashLoopFault",
            incident_type="crashloop_backoff",
            pod="pending-cpu-dbb65f567-hm7q6",
            severity="critical",
            first_seen="2026-12-19T14:00:01Z",
        ),
        incident(
            "inc-oom",
            alertname="KubePodOOMKilledFault",
            incident_type="oom_killed",
            pod="pending-cpu-dbb65f567-other",
            first_seen="2026-12-19T14:00:02Z",
        ),
    ]
    emitted: list[dict[str, Any]] = []
    for offset, alert in enumerate(alerts):
        emitted.extend(correlator.add(alert, topic="incidents", partition=0, offset=offset, now=1000.0 + offset))
    # Still inside the 120s window and no new incident forced a close.
    assert emitted == []
    assert correlator.open_groups() == {"faults/deployment/pending-cpu": 3}
    emitted = correlator.flush_due(now=1000.0 + 119.0)
    assert emitted == []
    emitted = correlator.flush_due(now=1000.0 + 120.0)
    assert len(emitted) == 1
    correlated = emitted[0]

    assert correlated["source"] == "correlator"
    assert correlated["correlation_id"] == correlated["incident_id"]
    assert correlated["event_count"] == 3
    assert correlated["severity"] == "critical"
    assert correlated["window_seconds"] == 120
    assert correlated["fingerprint"] == "correlated:faults/deployment/pending-cpu"

    correlation = correlated["correlation"]
    assert correlation["group_key"] == "faults/deployment/pending-cpu"
    assert correlation["member_count"] == 3
    assert correlation["member_incident_ids"] == ["inc-pending", "inc-crash", "inc-oom"]
    assert correlation["alertnames"] == [
        "KubePodPendingFault",
        "KubePodCrashLoopFault",
        "KubePodOOMKilledFault",
    ]
    assert correlation["max_severity"] == "critical"
    assert correlation["event_count"] == 3
    assert correlation["types"] == ["pod_pending", "crashloop_backoff", "oom_killed"]
    assert correlation["workload"]["deployment"] == "pending-cpu"
    assert correlation["workload"]["namespace"] == "faults"
    assert correlation["grouping"]["window_seconds"] == 120
    assert [member["incident_id"] for member in correlation["members"]] == [
        "inc-pending",
        "inc-crash",
        "inc-oom",
    ]

    # Dominant type: first member on a 1-1 tie; max severity propagated.
    assert correlated["type"] == "pod_pending"
    merged = correlated["event"]
    assert merged["source"] == "correlator"
    assert merged["payload"]["alertnames"] == correlation["alertnames"]
    assert merged["payload"]["member_count"] == 3
    assert merged["payload"]["event_count"] == 3
    assert len(merged["payload"]["correlated_alerts"]) == 3
    assert merged["payload"]["labels"]["pod"] == "pending-cpu-dbb65f567-hm7q6"
    assert merged["payload"]["alertname"] == "KubePodPendingFault"
    # Base incident fields are retained.
    for field in ("window_start", "window_end", "first_seen", "last_seen", "created_at"):
        assert correlated[field]
    assert correlated["last_seen"] >= correlated["first_seen"]


def test_correlation_id_is_deterministic_for_same_group():
    first = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    second = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    alerts = [
        incident("a", alertname="KubePodPendingFault"),
        incident("b", alertname="KubePodCrashLoopFault"),
    ]
    for offset, alert in enumerate(alerts):
        first.add(alert, topic="incidents", partition=0, offset=offset, now=1.0)
        second.add(alert, topic="incidents", partition=0, offset=offset, now=1.0)
    out_a = first.flush_all(now=2.0)[0]
    out_b = second.flush_all(now=2.0)[0]
    assert out_a["incident_id"] == out_b["incident_id"]
    assert out_a["event"]["event_id"] == out_b["event"]["event_id"]
    # A different member set yields a different id.
    third = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    third.add(incident("a", alertname="KubePodPendingFault"), offset=0, now=1.0)
    assert third.flush_all(now=2.0)[0]["incident_id"] != out_a["incident_id"]


def test_different_workloads_are_not_grouped():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    alerts = [
        incident("a1", alertname="KubePodPendingFault", pod="pending-cpu-aaa111bbb-aaaaa"),
        incident("a2", alertname="KubePodCrashLoopFault", pod="pending-cpu-aaa111bbb-bbbbb"),
        incident("b1", alertname="KubePodPendingFault", pod="pending-cpu-other-ccc222ddd-ccccc"),
        incident("c1", alertname="KubePodPendingFault", pod="other-app-ddd333eee-ddddd"),
    ]
    for offset, alert in enumerate(alerts):
        assert correlator.add(alert, topic="incidents", partition=0, offset=offset, now=10.0 + offset) == []
    assert set(correlator.open_groups()) == {
        "faults/deployment/pending-cpu",
        "faults/deployment/pending-cpu-other",
        "faults/deployment/other-app",
    }
    emitted = correlator.flush_all(now=20.0)
    assert len(emitted) == 3
    by_key = {item["correlation"]["group_key"]: item for item in emitted}
    assert by_key["faults/deployment/pending-cpu"]["event_count"] == 2
    assert by_key["faults/deployment/pending-cpu"]["severity"] == "warning"
    assert by_key["faults/deployment/pending-cpu-other"]["event_count"] == 1
    assert by_key["faults/deployment/other-app"]["event_count"] == 1


def test_incident_outside_window_starts_a_new_group_and_emits_previous():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    assert correlator.add(incident("a1"), offset=0, now=1000.0) == []
    # 120.5s later: outside the window -> first group emitted, new group opened.
    emitted = correlator.add(incident("a2"), offset=1, now=1120.5)
    assert len(emitted) == 1
    assert emitted[0]["event_count"] == 1
    assert emitted[0]["correlation"]["member_incident_ids"] == ["a1"]
    assert correlator.open_groups() == {"faults/deployment/pending-cpu": 1}
    emitted = correlator.flush_all(now=1121.0)
    assert len(emitted) == 1
    assert emitted[0]["correlation"]["member_incident_ids"] == ["a2"]


def test_incident_at_exact_window_boundary_is_still_grouped():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    correlator.add(incident("a1"), offset=0, now=1000.0)
    assert correlator.add(incident("a2"), offset=1, now=1120.0) == []
    emitted = correlator.flush_all(now=1120.0)
    assert len(emitted) == 1
    assert emitted[0]["event_count"] == 2


def test_commit_offsets_only_advance_past_flushed_groups():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    # offset 0 = group A, offset 1 = group B; flush A first, B must block commits.
    assert correlator.add(incident("a1", pod="app-a-111111111-aaaaa"), offset=0, now=1000.0, topic="incidents") == []
    assert correlator.add(incident("b1", pod="app-b-222222222-bbbbb"), offset=1, now=1001.0, topic="incidents") == []
    # New A incident outside the window closes A and emits it.
    emitted = correlator.add(
        incident("a2", pod="app-a-111111111-aaaaa"),
        offset=2,
        now=1121.0,
        topic="incidents",
    )
    assert len(emitted) == 1
    assert emitted[0]["correlation"]["group_key"] == "faults/deployment/app-a"
    # Only offset 0 is safe to commit: offset 1 (group B) and offset 2 (new A) are open.
    commits = correlator.take_committable()
    assert commits == {("incidents", 0): 1}
    assert correlator.take_committable() == {}
    # Flushing everything allows commit of the next offset (3).
    emitted = correlator.flush_all(now=1122.0)
    assert len(emitted) == 2
    assert correlator.take_committable() == {("incidents", 0): 3}


def test_poison_offsets_do_not_block_commit_and_are_not_correlated():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    correlator.add(incident("a1", pod="app-a-111111111-aaaaa"), offset=0, now=1000.0, topic="incidents")
    correlator.note_unparseable(topic="incidents", partition=0, offset=1)
    correlator.add(incident("a2", pod="app-a-111111111-aaaaa"), offset=2, now=1001.0, topic="incidents")
    assert correlator.open_groups() == {"faults/deployment/app-a": 2}
    emitted = correlator.flush_all(now=1002.0)
    assert len(emitted) == 1
    assert emitted[0]["event_count"] == 2
    assert emitted[0]["correlation"]["member_incident_ids"] == ["a1", "a2"]
    assert correlator.take_committable() == {("incidents", 0): 3}


def test_correlated_incident_is_not_grouped_with_plain_one():
    correlator = Correlator(window_seconds=120.0, now_iso=lambda: "T")
    correlated = correlator.flush_all(now=10.0)
    assert correlated == []

    plain = incident("p1", pod="pending-cpu-aaa111bbb-aaaaa")
    assert correlator.add(plain, offset=0, now=10.0) == []
    out = correlator.flush_all(now=11.0)[0]
    # A correlated incident carries a correlation object; re-consuming it (e.g.
    # as input to a second stage) should keep the same workload key.
    key = infer_workload(out)["key"]
    assert key == "faults/deployment/pending-cpu"
