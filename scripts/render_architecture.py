#!/usr/bin/env python3
"""Render docs/images/architecture.svg from a compact box/arrow description.

The diagram is deliberately code-generated so it can be regenerated as the
project moves from Day 3 (in progress) to Day 5 and Tier 2/3.
"""
from __future__ import annotations

from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "docs" / "images" / "architecture.svg"

WIDTH, HEIGHT = 1600, 930
COLORS = {
    "done": ("#e6f4ea", "#1a7f37", ""),
    "progress": ("#ddf4ff", "#0969da", ""),
    "planned": ("#f6f8fa", "#6e7781", ' stroke-dasharray="7 5"'),
}
FONT = "Segoe UI, Helvetica, Arial, sans-serif"
INK = "#1f2328"
MUTED = "#57606a"


def box(x, y, w, h, title, lines, status):
    fill, stroke, dash = COLORS[status]
    parts = [
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" '
        f'fill="{fill}" stroke="{stroke}" stroke-width="1.8"{dash}/>',
        f'<text x="{x + 16}" y="{y + 26}" font-family="{FONT}" font-size="15.5" '
        f'font-weight="700" fill="{INK}">{escape(title)}</text>',
    ]
    for i, line in enumerate(lines):
        parts.append(
            f'<text x="{x + 16}" y="{y + 47 + i * 18}" font-family="{FONT}" '
            f'font-size="12.5" fill="{MUTED}">{escape(line)}</text>'
        )
    return "\n".join(parts)


def arrow(x1, y1, x2, y2, *, dashed=False, both=False, label=None, label_xy=None):
    dash = ' stroke-dasharray="6 5"' if dashed else ""
    marker = ' marker-start="url(#arrowhead)"' if both else ""
    parts = [
        f'<path d="M {x1} {y1} L {x2} {y2}" fill="none" stroke="{MUTED}" '
        f'stroke-width="1.8"{dash} marker-end="url(#arrowhead)"{marker}/>'
    ]
    if label and label_xy:
        parts.append(
            f'<text x="{label_xy[0]}" y="{label_xy[1]}" font-family="{FONT}" '
            f'font-size="11" fill="{MUTED}">{escape(label)}</text>'
        )
    return "\n".join(parts)


def path(d, *, dashed=False, label=None, label_xy=None):
    dash = ' stroke-dasharray="6 5"' if dashed else ""
    parts = [
        f'<path d="{d}" fill="none" stroke="{MUTED}" stroke-width="1.8"{dash} '
        f'marker-end="url(#arrowhead)"/>'
    ]
    if label and label_xy:
        parts.append(
            f'<text x="{label_xy[0]}" y="{label_xy[1]}" font-family="{FONT}" '
            f'font-size="11" fill="{MUTED}">{escape(label)}</text>'
        )
    return "\n".join(parts)


def legend():
    items = [
        ("done", "Implemented / verified", 32),
        ("progress", "In verification / additional", 58),
        ("planned", "Planned (Tier 2 / Tier 4)", 84),
    ]
    out = []
    for status, text, y in items:
        fill, stroke, dash = COLORS[status]
        out.append(
            f'<rect x="1160" y="{y}" width="15" height="15" rx="3" fill="{fill}" '
            f'stroke="{stroke}" stroke-width="1.5"{dash}/>'
        )
        out.append(
            f'<text x="1183" y="{y + 12}" font-family="{FONT}" font-size="12.5" '
            f'fill="{MUTED}">{escape(text)}</text>'
        )
    return "\n".join(out)


def build():
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{HEIGHT}" '
        f'viewBox="0 0 {WIDTH} {HEIGHT}">',
        '<defs>',
        '<marker id="arrowhead" markerWidth="9" markerHeight="9" refX="8" refY="4.5" '
        'orient="auto"><path d="M0,0 L9,4.5 L0,9 z" fill="#57606a"/></marker>',
        '</defs>',
        '<rect width="100%" height="100%" fill="#ffffff"/>',
        f'<text x="40" y="48" font-family="{FONT}" font-size="30" font-weight="700" '
        f'fill="{INK}">EDAP - Event-Driven AIOps Agent Platform</text>',
        f'<text x="40" y="74" font-family="{FONT}" font-size="14" fill="{MUTED}">'
        'Kafka + Go event plane -> Python LangGraph agent -> human-in-the-loop executor. '
        'Solid = implemented / verified; dashed = planned or additional. Updated 2026-12-19.</text>',
        legend(),
    ]

    # Row 1: real alert source and gateway.
    parts += [
        box(40, 130, 180, 82, "kind cluster - real faults",
            ["faults/01-10 + lag/TTFT", "all 16 real-triggered 12/19"], "done"),
        box(250, 130, 180, 82, "kube-state-metrics",
            ["+ node-exporter", "Prometheus targets"], "done"),
        box(460, 130, 150, 82, "Prometheus", ["15s scrape / rules", "evaluation (in kind)"], "done"),
        box(640, 130, 170, 82, "Alertmanager", ["webhook receiver", "route: *Fault alerts"], "done"),
        box(840, 130, 170, 82, "Go gateway :18000", ["POST /webhook", "deterministic event_id"], "done"),
        box(1040, 130, 250, 82, "Kafka raw_events", ["3 partitions - key=fingerprint", "created by kafka-init"], "done"),
        box(1320, 130, 180, 82, "vLLM :18080 - live",
            ["Qwen2.5-1.5B", "TTFT + KV metrics"], "done"),
        box(840, 235, 170, 56, "Test payloads", ["scripts/examples"], "done"),
        arrow(220, 171, 250, 171),
        arrow(430, 171, 460, 171),
        arrow(610, 171, 640, 171),
        arrow(810, 171, 840, 171),
        arrow(1010, 171, 1040, 171),
        arrow(925, 235, 925, 212),
    ]

    # Row 2: stream processing and agent.
    parts += [
        box(1040, 310, 250, 130, "Go aggregator",
            ["consumer group - manual offset commit", "Redis idempotency (event_id)",
             "5 min fingerprint window", "retry/backoff -> dead_letter"], "done"),
        box(1320, 310, 140, 80, "Redis", ["processed keys", "window keys"], "done"),
        box(740, 310, 220, 80, "Kafka incidents", ["deduped window incidents", "3 partitions"], "done"),
        box(380, 300, 310, 150, "Python agent - live verified",
            ["FastAPI /diagnose + LangGraph", "MCP tools + RAG + Diagnosis",
             "guardrails (allowlist, budget,", "approval, evidence; RAG switch)",
             "live DeepSeek + Kafka consumer"], "done"),
        box(40, 310, 200, 80, "Kafka actions", ["diagnosis + proposal", "requires_approval flag"], "done"),
        box(40, 480, 200, 100, "Go executor - verified",
            ["approval state machine", "simulated execution", "idempotent action_id"], "done"),
        box(40, 640, 200, 64, "Postgres audit", ["approvals - actions - audit"], "done"),
        box(1040, 480, 250, 56, "Kafka dead_letter", ["poison JSON or retries exhausted"], "done"),
        arrow(1165, 212, 1165, 310, label="consume", label_xy=(1176, 265)),
        arrow(1040, 350, 960, 350, label="produce", label_xy=(975, 340)),
        arrow(740, 350, 690, 350),
        arrow(380, 350, 240, 350),
        arrow(140, 390, 140, 480),
        arrow(140, 580, 140, 640),
        arrow(1165, 440, 1165, 480, label="poison / exhausted", label_xy=(1175, 464)),
        arrow(1290, 350, 1320, 350),
        arrow(1320, 370, 1290, 370),
    ]

    # Agent tools.
    parts += [
        box(380, 555, 310, 100, "FastMCP server - live verified",
            ["MCP tools: query_metrics - k8s_describe", "k8s_logs - k8s_events - search_runbook",
             "calculate_capacity; 6 tools exposed"], "done"),
        box(380, 700, 310, 76, "RAG store - Chroma verified",
            ["121 chunks: runbooks + benchmark + docs",
             "ONNX MiniLM -> top-k + file#section"], "done"),
        box(740, 555, 270, 100, "Go gRPC tool-service - verified",
            ["Prometheus - K8s read-only - capacity", "auth - allowlist - rate limit - audit",
             "live MCP -> gRPC checks pass"], "done"),
        box(1040, 555, 250, 100, "Prometheus / K8s API",
            ["metrics - pods - nodes - PVCs", "events - logs (read-only)"], "done"),
        box(740, 700, 270, 76, "Evaluation - 192 tasks live",
            ["16 scenarios x 3 rounds x 4 arms",
             "RAG-on 100% / RAG-off 95.8-97.9%"], "done"),
        arrow(535, 450, 535, 555, label="MCP client", label_xy=(545, 505)),
        arrow(535, 655, 535, 700, label="search_runbook", label_xy=(545, 682)),
        arrow(690, 605, 740, 605, label="gRPC", label_xy=(700, 595)),
        arrow(1010, 605, 1040, 605),
    ]

    # Observability band.
    parts += [
        f'<text x="40" y="790" font-family="{FONT}" font-size="16" font-weight="700" '
        f'fill="{INK}">Observability</text>',
        f'<text x="160" y="790" font-family="{FONT}" font-size="12" fill="{MUTED}">'
        'Prometheus scrapes :9101 gateway / :9102 aggregator / :9103 lag / :9104 tool / :9105 fault-http / :18080 vLLM</text>',
        box(40, 805, 240, 70, "Grafana - 7 boards live",
            ["6 metric + Tempo tracing", "SLO + Loki + paging"], "done"),
        box(300, 805, 250, 70, "OpenTelemetry + Tempo",
            ["traceparent in Kafka headers", "17-span trace, 4 services - T2 done"], "done"),
        box(570, 805, 300, 70, "Kafka runtime monitoring - T3",
            ["kafka-exporter - lag - alerts", "verified live 12/19"], "done"),
        box(890, 805, 250, 70, "KEDA + Helm (T3)",
            ["ScaledObject: 0..3 on lag", "live scale drill 12/19"], "done"),
        box(1160, 805, 130, 70, "lag-exporter",
            [":9103 - done"], "done"),
        f'<text x="40" y="912" font-family="{FONT}" font-size="11.5" fill="{MUTED}">'
        'Verified 12/20: 8 fault classes / 16 scenarios -> incidents; MCP->gRPC->RAG; live agent; real K8s remediation + OPA; '
        'memory/correlator storm (6->3, A 3->1); RAG 287 live / RAGAS n=24; SLO/Loki/paging; security 38/38; Tier 3 KEDA; '
        'Tier 2 complete; 7 Grafana boards; cloud Terraform/GitOps static-validated. Open: MCP hardening, narrated demo, Tier 4.</text>',
    ]
    parts.append("</svg>")
    return "\n".join(parts) + "\n"


def main():
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(build(), encoding="utf-8")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
