#!/usr/bin/env python
"""Screenshot the executor approval console (GET /ui) with Playwright.

Uses the system Microsoft Edge channel by default (same as
scripts/screenshot_grafana.py); override with --channel chrome or
BROWSER_CHANNEL. The bearer token is read from --token-file so it is not
passed on the command line or printed.

Usage:
    .venv\\Scripts\\python.exe scripts/remediation/ui_screenshot.py \\
        --url http://127.0.0.1:18072 --token-file logs/remediation/auth-test-token.txt \\
        --out logs/remediation/ui-pending.png
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description="Screenshot the EDAP approval console")
    parser.add_argument("--url", default="http://127.0.0.1:18072", help="executor base URL")
    parser.add_argument("--token-file", default="", help="file containing EXECUTOR_API_TOKEN (never printed)")
    parser.add_argument("--out", required=True, help="output PNG path")
    parser.add_argument("--channel", default=os.environ.get("BROWSER_CHANNEL", "msedge"))
    parser.add_argument("--wait-ms", type=int, default=2500, help="wait after load for fetches to render")
    parser.add_argument("--width", type=int, default=1360)
    parser.add_argument("--height", type=int, default=1000)
    parser.add_argument("--click-approve", action="store_true", help="also click the first Approve button (manual UI check)")
    args = parser.parse_args()

    token = ""
    if args.token_file:
        token = Path(args.token_file).read_text(encoding="utf-8").strip()

    target = args.url.rstrip("/") + "/ui"
    if token:
        target += "?token=" + token

    try:
        from playwright.sync_api import sync_playwright
    except Exception as exc:  # noqa: BLE001
        print(f"playwright unavailable: {exc}", file=sys.stderr)
        return 2

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as p:
        browser = p.chromium.launch(channel=args.channel, headless=True, args=["--disable-gpu"])
        context = browser.new_context(viewport={"width": args.width, "height": args.height})
        page = context.new_page()
        page.goto(target, wait_until="domcontentloaded", timeout=30000)
        page.wait_for_timeout(args.wait_ms)
        # Report what the page rendered (no token).
        title = page.title()
        pending_cards = page.locator(".card.pending").count()
        recent_cards = page.locator("#recent .card").count()
        audit_rows = page.locator("#audit tbody tr").count()
        mode_text = page.locator("#modePill").inner_text()
        auth_text = page.locator("#authPill").inner_text()
        banner = page.locator("#banner").inner_text()
        print(f"title={title!r} mode={mode_text!r} auth={auth_text!r} pending_cards={pending_cards} recent_cards={recent_cards} audit_rows={audit_rows} banner={banner!r}")
        page.screenshot(path=str(out), full_page=True)
        print(f"screenshot saved: {out}")

        if args.click_approve and pending_cards > 0:
            # Manual UI check: click the first Approve button and wait for the banner/refresh.
            page.locator("[data-approve]").first.click()
            page.wait_for_timeout(6000)
            banner_after = page.locator("#banner").inner_text()
            print(f"after click banner={banner_after!r}")
            after_out = out.with_name(out.stem + "-after.png")
            page.screenshot(path=str(after_out), full_page=True)
            print(f"screenshot saved: {after_out}")
        browser.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
