#!/usr/bin/env python3
"""Capture the Tier 3 "EDAP - Kafka Runtime (Tier 3)" Grafana board.

Same approach as scripts/screenshot_boards.py (Playwright + system Edge, kiosk
mode, viewport sized to the rendered dashboard, normal screenshot), but for the
Tier 3 board only, so the 4-board screenshot set is untouched.

Requirements (dev-only): Playwright + Microsoft Edge; Grafana port-forward on
13000 (admin / password from GRAFANA_PASSWORD, default "aiops").

Usage (from the repo root):
    $env:GRAFANA_PASSWORD = "aiops"
    $env:TMP = "I:\\DATA\\学习\\个人项目\\event-driven-agent\\logs\\tmp"; $env:TEMP = $env:TMP
    .venv\\Scripts\\python.exe scripts/tier3-screenshot.py
    # -> docs/images/grafana-edap-kafka-runtime.png

Exit 0 on success; 1 if the board failed to load or --strict found query/panel
errors (PromQL errors, HTTP >=400 on /api/ds/query, error markers in the body).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent
BOARD_UID = "edap-kafka-runtime"
BOARD_FILE = "grafana-edap-kafka-runtime.png"
BOARD_TITLE = "EDAP - Kafka Runtime (Tier 3)"

ERROR_MARKERS = (
    "Panel data error",
    "Error loading",
    "Failed to load",
    "Parse error",
    "bad_data",
)


def main() -> int:
    parser = argparse.ArgumentParser(description="Screenshot the Tier 3 Kafka runtime board")
    parser.add_argument("--url", default=os.environ.get("GRAFANA_URL", "http://127.0.0.1:13000"))
    parser.add_argument("--user", default=os.environ.get("GRAFANA_USER", "admin"))
    parser.add_argument("--password", default=os.environ.get("GRAFANA_PASSWORD", "aiops"))
    parser.add_argument("--channel", default=os.environ.get("BROWSER_CHANNEL", "msedge"))
    parser.add_argument("--from", dest="time_from", default=os.environ.get("GRAFANA_FROM", "now-30m"))
    parser.add_argument("--to", dest="time_to", default=os.environ.get("GRAFANA_TO", "now"))
    parser.add_argument("--out", default=os.environ.get("GRAFANA_OUT", str(ROOT / "docs" / "images" / BOARD_FILE)))
    parser.add_argument("--width", type=int, default=1600)
    parser.add_argument("--height", type=int, default=1000)
    parser.add_argument("--wait-ms", type=int, default=6000)
    parser.add_argument("--max-height", type=int, default=4200)
    parser.add_argument("--strict", action="store_true")
    args = parser.parse_args()

    base = args.url.rstrip("/")
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    query_errors: list[str] = []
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

        def on_response(response) -> None:
            if "/api/ds/query" in response.url and response.status >= 400:
                query_errors.append(f"HTTP {response.status} {response.url}")

        page.on("response", on_response)
        try:
            page.goto(
                f"{base}/d/{BOARD_UID}/?orgId=1&from={args.time_from}&to={args.time_to}&kiosk",
                wait_until="networkidle",
            )
            page.wait_for_timeout(3000)
            for _ in range(4):
                scroll_h = int(page.evaluate("document.documentElement.scrollHeight"))
                current_h = page.viewport_size["height"]  # type: ignore[index]
                if scroll_h <= current_h:
                    break
                page.set_viewport_size({"width": args.width, "height": min(scroll_h + 8, args.max_height)})
                page.wait_for_timeout(1500)
            page.wait_for_timeout(args.wait_ms)
            try:
                page.wait_for_function(
                    "() => ![...document.querySelectorAll('button')].some(b => b.innerText.trim() === 'Cancel')",
                    timeout=10000,
                )
            except Exception:  # noqa: BLE001 - best-effort settle
                pass
            body = page.locator("body").inner_text()
            markers = [m for m in ERROR_MARKERS if m in body]
            if markers:
                query_errors.append(f"panel error markers: {markers}")
            if BOARD_UID not in page.url and "dashboard" not in page.url:
                query_errors.append(f"unexpected URL after navigation: {page.url}")
            page.screenshot(path=str(out))
            print(f"[{'ok' if not query_errors else 'WARN'}] {BOARD_UID}: wrote {out} (title={BOARD_TITLE!r}, url={page.url})")
            for err in query_errors:
                print(f"       - {err}")
            if query_errors:
                failures += 1
        except Exception as exc:  # noqa: BLE001
            failures += 1
            print(f"[FAIL] {BOARD_UID}: {exc}", file=sys.stderr)
        finally:
            page.remove_listener("response", on_response)
        browser.close()

    if failures and args.strict:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
