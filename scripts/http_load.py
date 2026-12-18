#!/usr/bin/env python3
"""Small real HTTP load generator for the 5xx fault scenarios.

Sends requests to the fault-injection service (/api) for a fixed duration and
prints a JSON summary of status codes. Uses only the standard library so it can
run anywhere; k6 is used for the larger Tier 2 load test.

Example:
    python scripts/http_load.py --url http://127.0.0.1:9105/api --rate 10 --duration 45
"""
from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.error
import urllib.request
from collections import Counter
from dataclasses import dataclass, field


@dataclass
class Stats:
    counts: Counter = field(default_factory=Counter)
    errors: Counter = field(default_factory=Counter)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record(self, code: int) -> None:
        with self.lock:
            self.counts[str(code)] += 1

    def error(self, kind: str) -> None:
        with self.lock:
            self.errors[kind] += 1


def worker(url: str, deadline: float, interval: float, timeout: float, stats: Stats) -> None:
    while time.monotonic() < deadline:
        started = time.monotonic()
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                response.read()
                stats.record(response.status)
        except urllib.error.HTTPError as exc:
            stats.record(exc.code)
        except Exception as exc:  # noqa: BLE001 - summarised as errors in output
            stats.error(type(exc).__name__)
        remaining = interval - (time.monotonic() - started)
        if remaining > 0:
            time.sleep(remaining)


def main() -> None:
    parser = argparse.ArgumentParser(description="HTTP load for the 5xx fault scenarios")
    parser.add_argument("--url", default="http://127.0.0.1:9105/api")
    parser.add_argument("--rate", type=float, default=10.0, help="target requests/second")
    parser.add_argument("--duration", type=float, default=45.0, help="seconds")
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=2.0, help="per-request timeout (s)")
    args = parser.parse_args()

    concurrency = max(1, args.concurrency)
    interval = concurrency / max(0.1, args.rate)
    deadline = time.monotonic() + max(1.0, args.duration)
    stats = Stats()
    threads = [
        threading.Thread(
            target=worker,
            args=(args.url, deadline, interval, args.timeout, stats),
            daemon=True,
        )
        for _ in range(concurrency)
    ]
    started = time.monotonic()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.monotonic() - started
    total = sum(stats.counts.values())
    result = {
        "url": args.url,
        "target_rate": args.rate,
        "concurrency": concurrency,
        "duration_seconds": round(elapsed, 2),
        "requests": total,
        "achieved_rps": round(total / elapsed, 2) if elapsed else 0.0,
        "status_counts": dict(sorted(stats.counts.items())),
        "errors": dict(stats.errors),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
