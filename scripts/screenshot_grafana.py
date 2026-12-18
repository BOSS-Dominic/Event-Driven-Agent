#!/usr/bin/env python3
"""Capture the EDAP Grafana dashboard with a local browser.

Requires Playwright (dev-only) and an existing Chromium/Edge install:

    pip install playwright
    GRAFANA_URL=http://127.0.0.1:13000 GRAFANA_USER=admin \
    GRAFANA_PASSWORD=aiops python scripts/screenshot_grafana.py

The browser is the system Microsoft Edge by default; set BROWSER_CHANNEL=chrome
or pass --channel to use another Chromium channel.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default=os.environ.get("GRAFANA_URL", "http://127.0.0.1:13000"))
    parser.add_argument("--user", default=os.environ.get("GRAFANA_USER", "admin"))
    parser.add_argument("--password", default=os.environ.get("GRAFANA_PASSWORD", ""))
    parser.add_argument("--channel", default=os.environ.get("BROWSER_CHANNEL", "msedge"))
    parser.add_argument("--uid", default=os.environ.get("GRAFANA_DASHBOARD_UID", "edap-pipeline"))
    parser.add_argument("--from", dest="time_from", default=os.environ.get("GRAFANA_FROM", "now-30m"))
    parser.add_argument("--to", dest="time_to", default=os.environ.get("GRAFANA_TO", "now"))
    parser.add_argument(
        "--out",
        default=str(ROOT / "docs" / "images" / "grafana-edap-pipeline.png"),
    )
    args = parser.parse_args()
    if not args.password:
        raise SystemExit("GRAFANA_PASSWORD (or --password) is required")

    base = args.url.rstrip("/")
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    with sync_playwright() as p:
        browser = p.chromium.launch(channel=args.channel, headless=True, args=["--disable-gpu"])
        context = browser.new_context(
            viewport={"width": 1600, "height": 1000},
            device_scale_factor=1,
            locale="en-US",
        )
        page = context.new_page()
        page.goto(f"{base}/login", wait_until="networkidle")
        page.fill('input[name="user"]', args.user)
        page.fill('input[name="password"]', args.password)
        page.locator('button[type="submit"]').first.click()
        page.wait_for_url(lambda url: "/login" not in url, timeout=30000)
        page.goto(
            f"{base}/d/{args.uid}/edap-event-pipeline"
            f"?orgId=1&from={args.time_from}&to={args.time_to}&kiosk",
            wait_until="networkidle",
        )
        # Give Prometheus panels one refresh cycle to render real samples.
        page.wait_for_timeout(8000)
        page.screenshot(path=str(out), full_page=True)
        browser.close()
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
