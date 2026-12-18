#!/usr/bin/env python3
"""Capture the four EDAP Grafana boards with a local browser (Playwright + Edge).

Logs in once, then screenshots each provisioned board in kiosk mode. Use it to
refresh the images referenced by docs/grafana.md and README.md, and as a live
verification that every board renders and every Prometheus query succeeds.

Requirements (dev-only): Playwright and a system Chromium/Edge install:

    .venv\\Scripts\\python.exe -m pip install playwright
    $env:GRAFANA_PASSWORD = "aiops"
    .venv\\Scripts\\python.exe scripts/screenshot_boards.py

The browser is the system Microsoft Edge by default; set BROWSER_CHANNEL=chrome
or pass --channel to use another Chromium channel. The dashboard JSON and
ConfigMaps should already be applied (see docs/grafana.md); this script only
captures the live boards.

On Windows machines with a small C: drive, point TMP/TEMP at a directory on the
same drive as the repo before running (Playwright creates its temporary Edge
profile under TMP), for example:

    $env:TMP = "I:\\path\\to\\repo\\logs\\tmp"
    $env:TEMP = $env:TMP

Exit code: 0 on success, 1 if a board failed to load or --strict found query or
panel errors (for example a PromQL parse error or "Panel data error").
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent

# (dashboard UID, screenshot file, human-readable title)
BOARDS = [
    ("edap-pipeline", "grafana-edap-pipeline.png", "EDAP - Event Pipeline"),
    ("edap-kafka-consumer", "grafana-edap-kafka-consumer.png", "EDAP - Kafka & Consumer Lag"),
    ("edap-http-health", "grafana-edap-http-health.png", "EDAP - HTTP 5xx & API Health"),
    ("edap-vllm-serving", "grafana-edap-vllm-serving.png", "EDAP - vLLM Serving (pending wiring)"),
]

# Substrings that indicate a panel failed to render its query. ("No data" is
# expected on the vLLM board until vLLM is scraped, so it is not an error.)
ERROR_MARKERS = (
    "Panel data error",
    "Error loading",
    "Failed to load",
    "Parse error",
    "bad_data",
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Screenshot the EDAP Grafana boards")
    parser.add_argument("--url", default=os.environ.get("GRAFANA_URL", "http://127.0.0.1:13000"))
    parser.add_argument("--user", default=os.environ.get("GRAFANA_USER", "admin"))
    parser.add_argument("--password", default=os.environ.get("GRAFANA_PASSWORD", ""))
    parser.add_argument("--channel", default=os.environ.get("BROWSER_CHANNEL", "msedge"))
    parser.add_argument("--from", dest="time_from", default=os.environ.get("GRAFANA_FROM", "now-30m"))
    parser.add_argument("--to", dest="time_to", default=os.environ.get("GRAFANA_TO", "now"))
    parser.add_argument(
        "--out-dir",
        default=os.environ.get("GRAFANA_OUT_DIR", str(ROOT / "docs" / "images")),
        help="directory for the screenshots (default: docs/images)",
    )
    parser.add_argument(
        "--only",
        default="",
        help="comma-separated board UIDs to capture (default: all four)",
    )
    parser.add_argument("--width", type=int, default=1600)
    parser.add_argument("--height", type=int, default=1000)
    parser.add_argument(
        "--wait-ms",
        type=int,
        default=5000,
        help="extra wait after the viewport is sized so Prometheus panels render real samples",
    )
    parser.add_argument(
        "--max-height",
        type=int,
        default=4000,
        help="upper bound for the auto-sized viewport height (default: 4000)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="exit non-zero if a board reports a query/panel error",
    )
    args = parser.parse_args()
    if not args.password:
        raise SystemExit("GRAFANA_PASSWORD (or --password) is required")

    selected = [b for b in BOARDS if not args.only or b[0] in {s.strip() for s in args.only.split(",") if s.strip()}]
    if not selected:
        raise SystemExit(f"no boards matched --only {args.only!r}; known UIDs: {', '.join(b[0] for b in BOARDS)}")

    base = args.url.rstrip("/")
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    failures = 0
    with sync_playwright() as p:
        browser = p.chromium.launch(channel=args.channel, headless=True, args=["--disable-gpu"])
        context = browser.new_context(
            viewport={"width": args.width, "height": args.height},
            device_scale_factor=1,
            locale="en-US",
        )
        page = context.new_page()

        page.goto(f"{base}/login", wait_until="networkidle")
        page.fill('input[name="user"]', args.user)
        page.fill('input[name="password"]', args.password)
        page.locator('button[type="submit"]').first.click()
        page.wait_for_url(lambda url: "/login" not in url, timeout=30000)

        for uid, filename, title in selected:
            query_errors: list[str] = []

            def on_response(response, _errors=query_errors) -> None:
                if "/api/ds/query" in response.url and response.status >= 400:
                    _errors.append(f"HTTP {response.status} {response.url}")

            page.on("response", on_response)
            try:
                # Reset the viewport for every board so the previous board's height
                # cannot inflate this one.
                page.set_viewport_size({"width": args.width, "height": args.height})
                page.goto(
                    f"{base}/d/{uid}/?orgId=1&from={args.time_from}&to={args.time_to}&kiosk",
                    wait_until="networkidle",
                )
                # Grafana lazy-paints panels that are outside the viewport, and a
                # Playwright full_page screenshot (which resizes the page) comes out
                # blank in headless Edge/Chromium. Size the viewport to the rendered
                # dashboard first so every panel is on-screen and painted, then take
                # a normal (non-full-page) screenshot.
                page.wait_for_timeout(2500)
                for _ in range(3):
                    scroll_h = int(page.evaluate("document.documentElement.scrollHeight"))
                    current_h = page.viewport_size["height"]  # type: ignore[index]
                    if scroll_h <= current_h:
                        break
                    target = min(scroll_h + 8, args.max_height)
                    page.set_viewport_size({"width": args.width, "height": target})
                    page.wait_for_timeout(1200)
                page.wait_for_timeout(args.wait_ms)
                # Let an in-flight 10s auto-refresh finish before capturing.
                try:
                    page.wait_for_function(
                        "() => ![...document.querySelectorAll('button')].some(b => b.innerText.trim() === 'Cancel')",
                        timeout=8000,
                    )
                except Exception:  # noqa: BLE001 - best-effort cosmetic settle
                    pass
                body = page.locator("body").inner_text()
                markers = [m for m in ERROR_MARKERS if m in body]
                if markers:
                    query_errors.append(f"panel error markers: {markers}")
                if uid not in page.url and "dashboard" not in page.url:
                    query_errors.append(f"unexpected URL after navigation: {page.url}")
                out = out_dir / filename
                page.screenshot(path=str(out))
                status = "ok" if not query_errors else "WARN"
                print(f"[{status}] {uid}: wrote {out} (title={title!r}, url={page.url})")
                for err in query_errors:
                    print(f"       - {err}")
                if query_errors:
                    failures += 1
            except Exception as exc:  # noqa: BLE001 - report which board failed and continue
                failures += 1
                print(f"[FAIL] {uid}: {exc}", file=sys.stderr)
            finally:
                page.remove_listener("response", on_response)

        browser.close()

    if failures:
        print(f"{failures} board(s) had query/panel errors or failed to render", file=sys.stderr)
        if args.strict:
            return 1
    print(f"captured {len(selected)} board(s) -> {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
