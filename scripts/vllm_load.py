#!/usr/bin/env python3
"""Concurrent load generator for the vLLM TTFT scenarios.

Sends OpenAI-compatible chat completion requests to the vLLM endpoint. TTFT
itself is measured by vLLM's Prometheus histogram
(`vllm:time_to_first_token_seconds_bucket`); this script only creates real
load and reports client-observed request statistics.

Examples:
    # variant A: many short concurrent requests (queueing)
    python scripts/vllm_load.py --concurrency 64 --prompt-chars 300 --duration 90

    # variant B: long, UNIQUE prompts to fill the KV cache (prefix caching cannot
    # share prefixes, so KV usage approaches saturation and preemptions occur)
    python scripts/vllm_load.py --concurrency 32 --prompt-chars 8000 --unique-prompts --duration 90
"""
from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
import uuid
from collections import Counter

import httpx

PROMPT_UNIT = (
    "The Kubernetes node reported repeated scheduling failures and elevated "
    "request latency. Summarize the likely cause, cite the relevant evidence, "
    "and propose a cautious remediation that requires operator approval. "
)


def make_prompt(chars: int) -> str:
    return (PROMPT_UNIT * (chars // len(PROMPT_UNIT) + 1))[:chars]


async def worker(
    client: httpx.AsyncClient,
    url: str,
    model: str,
    prompt: str,
    max_tokens: int,
    deadline: float,
    stats: dict,
    unique_prompts: bool = False,
) -> None:
    while time.monotonic() < deadline:
        started = time.monotonic()
        # A unique leading nonce defeats prefix-cache sharing between requests,
        # which is required for a real KV-cache-pressure load.
        request_prompt = f"[{uuid.uuid4().hex}] {prompt}" if unique_prompts else prompt
        try:
            response = await client.post(
                url,
                json={
                    "model": model,
                    "messages": [{"role": "user", "content": request_prompt}],
                    "max_tokens": max_tokens,
                    "temperature": 0,
                },
            )
            elapsed = time.monotonic() - started
            stats["status"][str(response.status_code)] += 1
            stats["latencies"].append(elapsed)
        except Exception as exc:  # noqa: BLE001 - summarised in output
            stats["errors"][type(exc).__name__] += 1


async def main() -> None:
    parser = argparse.ArgumentParser(description="Load generator for vLLM TTFT scenarios")
    parser.add_argument("--base-url", default="http://127.0.0.1:18080")
    parser.add_argument("--model", default="qwen-1.5b")
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--duration", type=float, default=60.0)
    parser.add_argument("--prompt-chars", type=int, default=400)
    parser.add_argument("--max-tokens", type=int, default=128)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--label", default="ttft-load")
    parser.add_argument(
        "--unique-prompts",
        action="store_true",
        help="prefix each request with a unique nonce so prefix caching cannot share KV",
    )
    args = parser.parse_args()

    url = f"{args.base_url.rstrip('/')}/v1/chat/completions"
    prompt = make_prompt(args.prompt_chars)
    stats = {
        "status": Counter(),
        "errors": Counter(),
        "latencies": [],
    }
    deadline = time.monotonic() + max(1.0, args.duration)
    started = time.monotonic()
    limits = httpx.Limits(
        max_connections=args.concurrency, max_keepalive_connections=args.concurrency
    )
    async with httpx.AsyncClient(timeout=args.timeout, limits=limits) as client:
        await asyncio.gather(
            *[
                worker(
                    client,
                    url,
                    args.model,
                    prompt,
                    args.max_tokens,
                    deadline,
                    stats,
                    unique_prompts=args.unique_prompts,
                )
                for _ in range(args.concurrency)
            ]
        )
    elapsed = time.monotonic() - started
    latencies = sorted(stats["latencies"])
    total = sum(stats["status"].values())
    result = {
        "label": args.label,
        "url": url,
        "model": args.model,
        "concurrency": args.concurrency,
        "prompt_chars": args.prompt_chars,
        "max_tokens": args.max_tokens,
        "unique_prompts": args.unique_prompts,
        "duration_seconds": round(elapsed, 2),
        "requests": total,
        "achieved_rps": round(total / elapsed, 2) if elapsed else 0.0,
        "status_counts": dict(sorted(stats["status"].items())),
        "errors": dict(stats["errors"]),
        "latency_p50_s": round(statistics.median(latencies), 3) if latencies else None,
        "latency_p95_s": round(latencies[int(len(latencies) * 0.95) - 1], 3)
        if latencies
        else None,
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
