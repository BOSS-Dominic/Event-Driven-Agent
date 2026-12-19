"""Run real RAGAS metrics over the RAG-on E2 sample set (24 samples; --limit 12
reproduces the original n=12 baseline subset).

This script MUST run with the isolated RAGAS venv (see docs/ragas.md):

    logs/ragas-venv/Scripts/python.exe eval/ragas/run_ragas.py
    logs/ragas-venv/Scripts/python.exe eval/ragas/run_ragas.py --limit 12 --tag 2026-12-20-n12

It uses the real ``ragas`` package (v0.4.4, collections metrics):
  - faithfulness
  - answer_relevancy
  - context_precision_with_reference (reported as context_precision)
  - context_recall

Judge LLM: DeepSeek ``deepseek-chat`` via the OpenAI-compatible endpoint from
``.env`` (``LLM_BASE_URL`` / ``LLM_API_KEY`` / ``LLM_MODEL``; the key is never
printed). Answer-relevancy embeddings: the same local ONNX all-MiniLM-L6-v2
model used by the RAG index (loaded from the project venv, no API key).

Outputs (versioned):
  eval/results/ragas-<tag>/samples.json
  eval/results/ragas-<tag>/results.json
  eval/results/ragas-<tag>/judge_config.json
  eval/results/ragas-<tag>/summary.md
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import importlib.metadata
import json
import os
import platform
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO = Path(__file__).resolve().parents[2]
VERSION = "2026-12-20"


def load_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv(REPO / ".env")
    except Exception as exc:  # noqa: BLE001 - env may already be exported
        print(f"[warn] could not load .env via python-dotenv: {exc}")


def main_venv_site_packages() -> Path:
    """Locate the project venv (has chromadb/onnxruntime for the embedding model)."""
    candidates = [
        REPO / ".venv" / "Lib" / "site-packages",
        REPO / ".venv" / "lib" / "python3.10" / "site-packages",
        REPO / ".venv" / "lib" / "python3.11" / "site-packages",
    ]
    for candidate in candidates:
        if candidate.is_dir():
            return candidate
    raise FileNotFoundError(
        "cannot find the project venv site-packages; pass --chroma-site-packages"
    )


def make_embedding(chroma_site_packages: str):
    """Modern ragas embedding adapter around Chroma's ONNX all-MiniLM-L6-v2."""
    import asyncio as _asyncio

    from ragas.embeddings.base import BaseRagasEmbedding

    sys.path.append(str(Path(chroma_site_packages).resolve()))
    from chromadb.utils.embedding_functions import DefaultEmbeddingFunction

    class LocalONNXEmbedding(BaseRagasEmbedding):
        name = "all-MiniLM-L6-v2 (ONNX, local CPU; Chroma DefaultEmbeddingFunction)"
        dimensions = 384

        def __init__(self) -> None:
            super().__init__()
            self._function = DefaultEmbeddingFunction()

        def embed_text(self, text: str, **kwargs: Any) -> list[float]:
            return [float(value) for value in self._function([text])[0]]

        async def aembed_text(self, text: str, **kwargs: Any) -> list[float]:
            return await _asyncio.to_thread(self.embed_text, text)

        def embed_texts(self, texts: list[str], **kwargs: Any) -> list[list[float]]:
            if not texts:
                return []
            return [
                [float(value) for value in vector]
                for vector in self._function(list(texts))
            ]

        async def aembed_texts(self, texts: list[str], **kwargs: Any) -> list[list[float]]:
            return await _asyncio.to_thread(self.embed_texts, texts)

    return LocalONNXEmbedding()


def prompt_info(prompt: Any) -> dict[str, Any]:
    instruction = getattr(prompt, "instruction", None) or ""
    examples = getattr(prompt, "examples", None) or []
    return {
        "class": type(prompt).__name__,
        "language": getattr(prompt, "language", None),
        "instruction": instruction,
        "instruction_sha256": hashlib.sha256(instruction.encode("utf-8")).hexdigest()[:16],
        "n_examples": len(examples),
    }


def metric_prompts(metric: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key in (
        "statement_generator_prompt",
        "nli_statement_prompt",
        "prompt",
        "question_generation",
    ):
        prompt = getattr(metric, key, None)
        if prompt is not None:
            out[key] = prompt_info(prompt)
    return out


def version_of(package: str) -> str | None:
    try:
        return importlib.metadata.version(package)
    except Exception:  # noqa: BLE001
        return None


def build_metrics(llm: Any, embeddings: Any, selected: list[str]):
    """Return [(name, metric, fields)] for the requested RAGAS metrics."""
    from ragas.metrics.collections import (
        AnswerRelevancy,
        ContextPrecisionWithReference,
        ContextRecall,
        Faithfulness,
    )

    catalogue = {
        "faithfulness": (
            lambda: Faithfulness(llm=llm),
            ("user_input", "response", "retrieved_contexts"),
        ),
        "answer_relevancy": (
            lambda: AnswerRelevancy(llm=llm, embeddings=embeddings),
            ("user_input", "response"),
        ),
        "context_precision": (
            lambda: ContextPrecisionWithReference(llm=llm),
            ("user_input", "reference", "retrieved_contexts"),
        ),
        "context_recall": (
            lambda: ContextRecall(llm=llm),
            ("user_input", "retrieved_contexts", "reference"),
        ),
    }
    built = []
    for name in selected:
        if name not in catalogue:
            raise SystemExit(f"unknown metric {name!r}; choose from {list(catalogue)}")
        factory, fields = catalogue[name]
        built.append((name, factory(), fields))
    return built


async def call_metric(
    metric: Any,
    fields: tuple[str, ...],
    sample: dict[str, Any],
    semaphore: asyncio.Semaphore,
    retries: int,
) -> dict[str, Any]:
    kwargs = {field: sample[field] for field in fields}
    error: str | None = None
    attempts = 0
    started = time.perf_counter()
    async with semaphore:
        for attempt in range(1, retries + 1):
            attempts = attempt
            try:
                result = await metric.ascore(**kwargs)
                raw = result.to_dict() if hasattr(result, "to_dict") else {"result": result.value}
                return {
                    "value": float(result.value),
                    "raw": raw,
                    "attempts": attempts,
                    "elapsed_s": round(time.perf_counter() - started, 2),
                    "error": None,
                }
            except Exception as exc:  # noqa: BLE001 - retried and recorded
                error = f"{type(exc).__name__}: {exc}"
                print(
                    f"[retry {attempt}/{retries}] {sample['sample_id']} metric={metric.name} "
                    f"{type(exc).__name__}: {str(exc)[:160]}",
                    flush=True,
                )
                if attempt < retries:
                    await asyncio.sleep(min(2 * attempt, 8))
    return {
        "value": None,
        "raw": None,
        "attempts": attempts,
        "elapsed_s": round(time.perf_counter() - started, 2),
        "error": error,
    }


def summarize(values: list[float]) -> dict[str, Any]:
    import statistics

    if not values:
        return {"n": 0, "mean": None, "median": None, "min": None, "max": None, "stdev": None}
    return {
        "n": len(values),
        "mean": round(statistics.fmean(values), 4),
        "median": round(statistics.median(values), 4),
        "min": round(min(values), 4),
        "max": round(max(values), 4),
        "stdev": round(statistics.pstdev(values), 4) if len(values) > 1 else 0.0,
    }


def write_summary_md(path: Path, payload: dict[str, Any]) -> None:
    lines: list[str] = []
    n_samples = payload["n_samples"]
    lines.append(
        f"# RAGAS subset — real `ragas` metrics on {n_samples} RAG-on E2 answers ({payload['tag']})"
    )
    lines.append("")
    lines.append(f"Run: `{payload['run_id']}` · started {payload['started_at']} · completed {payload['completed_at']}")
    lines.append("")
    lines.append("## What ran")
    lines.append("")
    lines.append(f"- **Real RAGAS package**: `ragas=={payload['versions']['ragas']}`, Python {payload['versions']['python']}, isolated venv `logs/ragas-venv` (does not touch `.venv`).")
    lines.append(f"- **Judge LLM**: `{payload['judge']['model']}` at `{payload['judge']['base_url']}` via `ragas.llms.llm_factory` (instructor adapter); API key read from gitignored `.env`, never logged.")
    lines.append(f"- **Answer-relevancy embeddings**: {payload['embeddings']['for_answer_relevancy']}")
    lines.append(f"- **Metrics**: {', '.join(payload['metric_names'])} (RAGAS 0.4.4 `ragas.metrics.collections`).")
    lines.append(f"- **Samples**: {n_samples} RAG-on answers from E2-final (`eval/results/agent_runs.jsonl`). {payload.get('selection_rule', '')}")
    lines.append("- **Reference** = scenario `expected_root_cause` from `scenarios/scenarios.yaml`.")
    lines.append("- **Contexts** = the cited runbook/document sections (full section text) + the observed evidence items (Kubernetes/Prometheus/tool observations), in evidence order. Reconstructed from the cited `file#section` references; raw top-k retrieval payloads were not persisted in E2. See `samples.json`.")
    lines.append("")
    lines.append("## Metric definitions (RAGAS)")
    lines.append("")
    for name in payload["metric_names"]:
        definition = payload["metric_definitions"][name]
        lines.append(f"- **{name}**: {definition}")
    lines.append("")
    lines.append("## Aggregate results")
    lines.append("")
    lines.append("| metric | n | mean | median | min | max | stdev |")
    lines.append("|---|---|---|---|---|---|---|")
    for name in payload["metric_names"]:
        stats = payload["summary"][name]
        lines.append(
            f"| {name} | {stats['n']} | {stats['mean']} | {stats['median']} | {stats['min']} | {stats['max']} | {stats['stdev']} |"
        )
    lines.append("")
    lines.append("## Per-sample results")
    lines.append("")
    lines.append("| sample | group | scenario | arm | round | contexts (sections+evidence) | " + " | ".join(payload["metric_names"]) + " |")
    lines.append("|---|---|---|---|---|---|---|" + "---|" * len(payload["metric_names"]))
    for sample in payload["samples"]:
        metrics = sample["metrics"]
        cells = []
        for name in payload["metric_names"]:
            entry = metrics.get(name, {})
            value = entry.get("value")
            cells.append("ERR" if value is None else f"{value:.4f}")
        meta = sample["context_meta"]
        sections = sum(1 for item in meta if item["kind"] == "cited_section")
        evidence = sum(1 for item in meta if item["kind"] == "observed_evidence")
        lines.append(
            f"| {sample['sample_id']} | {sample.get('sample_group', '')} | {sample['scenario_id']} | {sample['arm']} | {sample['round']} | {len(meta)} ({sections}+{evidence}) | "
            + " | ".join(cells)
            + " |"
        )
    lines.append("")
    errors = [
        (sample["sample_id"], name, entry.get("error"))
        for sample in payload["samples"]
        for name, entry in sample["metrics"].items()
        if entry.get("error")
    ]
    lines.append("## Errors")
    lines.append("")
    if errors:
        for sample_id, name, error in errors:
            lines.append(f"- {sample_id} / {name}: {error}")
    else:
        lines.append("None — all metric calls succeeded.")
    lines.append("")
    lines.append("## Reproduce")
    lines.append("")
    lines.append("```powershell")
    lines.append("$env:NO_PROXY='127.0.0.1,localhost'")
    lines.append(".venv\\Scripts\\python.exe eval\\ragas\\build_dataset.py")
    lines.append("logs\\ragas-venv\\Scripts\\python.exe eval\\ragas\\run_ragas.py")
    lines.append("```")
    lines.append("")
    lines.append("Raw metrics, per-call reasons and prompt hashes: `results.json`, `judge_config.json`.")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


async def run(args: argparse.Namespace) -> dict[str, Any]:
    load_env()
    from openai import AsyncOpenAI
    from ragas.llms import llm_factory

    payload = json.loads(Path(args.samples).read_text("utf-8"))
    samples: list[dict[str, Any]] = payload["samples"]
    if args.limit:
        samples = samples[: args.limit]
    selected = [name.strip() for name in args.metrics.split(",") if name.strip()]

    model = args.model or os.getenv("LLM_MODEL", "deepseek-chat")
    base_url = args.base_url or os.getenv("LLM_BASE_URL", "https://api.deepseek.com/v1")
    api_key = os.getenv("LLM_API_KEY", "")
    if not api_key:
        raise SystemExit("LLM_API_KEY is not set (load it from the gitignored .env)")
    if not Path(args.samples).is_file():
        raise SystemExit(
            f"missing samples file {args.samples}; run eval/ragas/build_dataset.py first"
        )

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    started_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    run_id = f"ragas-subset-{args.tag}"

    client = AsyncOpenAI(api_key=api_key, base_url=base_url, timeout=args.timeout)
    llm = llm_factory(model, client=client)
    embeddings = make_embedding(args.chroma_site_packages)
    metrics = build_metrics(llm, embeddings, selected)
    print(
        f"[ragas] run={run_id} model={model} base_url={base_url} samples={len(samples)} "
        f"metrics={selected} concurrency={args.concurrency}",
        flush=True,
    )

    metric_definitions = {
        "faithfulness": (
            "RAGAS Faithfulness: proportion of claims in the response that are supported by "
            "the retrieved contexts (LLM statement extraction + NLI verification)."
        ),
        "answer_relevancy": (
            "RAGAS Answer Relevancy: mean cosine similarity between the original user input "
            "and questions generated from the response by the judge (strictness=3); "
            "noncommittal answers are penalized. Embeddings: local ONNX all-MiniLM-L6-v2."
        ),
        "context_precision": (
            "RAGAS Context Precision (LLMContextPrecisionWithReference): rank-weighted "
            "precision of the retrieved contexts judged useful for arriving at the reference "
            "answer. RAGAS metric name: context_precision_with_reference."
        ),
        "context_recall": (
            "RAGAS Context Recall: proportion of reference-answer claims that can be "
            "attributed to the retrieved contexts (LLM classification against the reference)."
        ),
    }

    judge_config: dict[str, Any] = {
        "run_id": run_id,
        "tag": args.tag,
        "judge": {
            "model": model,
            "base_url": base_url,
            "api_key": "<from .env; not recorded>",
            "client": "openai.AsyncOpenAI via ragas.llms.llm_factory (instructor adapter)",
            "temperature": "0.01 (ragas 0.4.4 InstructorModelArgs default, not overridden)",
            "top_p": "0.1 (ragas 0.4.4 InstructorModelArgs default)",
            "max_tokens": "1024 (ragas 0.4.4 InstructorModelArgs default; long judge outputs can be truncated -> IncompleteOutputException -> retried)",
            "timeout_s": args.timeout,
            "max_attempts": args.retries,
        },
        "embeddings": {
            "for_answer_relevancy": "all-MiniLM-L6-v2 (ONNX, local CPU via Chroma DefaultEmbeddingFunction from the project .venv)",
            "site_packages_used": args.chroma_site_packages,
        },
        "metrics": {
            name: {
                "ragas_class": type(metric).__name__,
                "ragas_metric_name": getattr(metric, "name", name),
                "fields": list(fields),
                "definition": metric_definitions.get(name, ""),
                "prompts": metric_prompts(metric),
            }
            for name, metric, fields in metrics
        },
        "reference": "scenarios/scenarios.yaml::expected_root_cause",
        "contexts": payload.get("contexts_definition", ""),
        "selection": payload.get("selection_rule", ""),
        "samples_file": str(Path(args.samples)),
        "ragas_version": version_of("ragas"),
        "versions": {
            "ragas": version_of("ragas"),
            "openai": version_of("openai"),
            "instructor": version_of("instructor"),
            "langchain": version_of("langchain"),
            "langchain_core": version_of("langchain-core"),
            "python": platform.python_version(),
        },
    }

    semaphore = asyncio.Semaphore(args.concurrency)
    tasks: list[tuple[int, str, asyncio.Task[dict[str, Any]]]] = []
    for index, sample in enumerate(samples):
        for name, metric, fields in metrics:
            tasks.append(
                (
                    index,
                    name,
                    asyncio.create_task(
                        call_metric(metric, fields, sample, semaphore, args.retries)
                    ),
                )
            )
    values = await asyncio.gather(*(task for _, _, task in tasks), return_exceptions=True)
    per_sample: dict[int, dict[str, Any]] = {
        index: {"metrics": {}} for index in range(len(samples))
    }
    for (index, name, _), outcome in zip(tasks, values):
        if isinstance(outcome, Exception):
            outcome = {
                "value": None,
                "raw": None,
                "attempts": 0,
                "elapsed_s": 0.0,
                "error": f"{type(outcome).__name__}: {outcome}",
            }
        per_sample[index]["metrics"][name] = outcome
        sample = samples[index]
        print(
            f"[done] {sample['sample_id']} {name}={outcome['value']} "
            f"({outcome['elapsed_s']}s, attempts={outcome['attempts']})"
            + (f" ERROR={outcome['error']}" if outcome.get("error") else ""),
            flush=True,
        )

    result_samples: list[dict[str, Any]] = []
    for index, sample in enumerate(samples):
        result_samples.append(
            {
                "sample_id": sample["sample_id"],
                "sample_group": sample.get("sample_group"),
                "scenario_id": sample["scenario_id"],
                "fault_class": sample.get("fault_class"),
                "arm": sample["arm"],
                "aggregation": sample["aggregation"],
                "round": sample["round"],
                "incident_id": sample["incident_id"],
                "user_input": sample["user_input"],
                "response": sample["response"],
                "reference": sample["reference"],
                "retrieved_contexts": sample["retrieved_contexts"],
                "context_meta": sample["context_meta"],
                "cited_runbook_refs": sample["cited_runbook_refs"],
                "resolved_section_paths": sample["resolved_section_paths"],
                "citation_hit": sample["citation_hit"],
                "search_queries": sample.get("search_queries", []),
                "metrics": per_sample[index]["metrics"],
            }
        )

    summary: dict[str, Any] = {}
    for name in selected:
        summary[name] = summarize(
            [
                item["metrics"][name]["value"]
                for item in result_samples
                if item["metrics"].get(name, {}).get("value") is not None
            ]
        )

    completed_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    result_payload: dict[str, Any] = {
        "run_id": run_id,
        "tag": args.tag,
        "version": args.tag,
        "started_at": started_at,
        "completed_at": completed_at,
        "n_samples": len(result_samples),
        "metric_names": selected,
        "metric_definitions": metric_definitions,
        "judge": judge_config["judge"],
        "embeddings": judge_config["embeddings"],
        "contexts_definition": payload.get("contexts_definition", ""),
        "selection_rule": payload.get("selection_rule", ""),
        "versions": judge_config["versions"],
        "summary": summary,
        "samples": result_samples,
    }

    (out_dir / "results.json").write_text(
        json.dumps(result_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (out_dir / "judge_config.json").write_text(
        json.dumps(judge_config, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (out_dir / "samples.json").write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    write_summary_md(out_dir / "summary.md", result_payload)
    print(f"wrote {out_dir / 'results.json'}", flush=True)
    print(f"wrote {out_dir / 'summary.md'}", flush=True)
    for name in selected:
        stats = summary[name]
        print(
            f"[summary] {name}: mean={stats['mean']} median={stats['median']} "
            f"min={stats['min']} max={stats['max']} n={stats['n']}",
            flush=True,
        )
    return result_payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--samples", default=str(REPO / "eval" / "ragas" / "samples.json"))
    parser.add_argument(
        "--out-dir",
        default=None,
        help="output directory (default: eval/results/ragas-<tag>)",
    )
    parser.add_argument("--tag", default=VERSION)
    parser.add_argument(
        "--metrics",
        default="faithfulness,answer_relevancy,context_precision,context_recall",
        help="comma-separated subset of ragas metrics",
    )
    parser.add_argument("--model", default=None, help="judge model (default: LLM_MODEL from .env)")
    parser.add_argument("--base-url", default=None, help="OpenAI-compatible base URL")
    parser.add_argument("--chroma-site-packages", default=None)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--retries", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--limit", type=int, default=0, help="only first N samples (smoke test)")
    args = parser.parse_args()
    if args.out_dir is None:
        # Versioned per tag, so a replicate run never overwrites the primary one.
        args.out_dir = str(REPO / "eval" / "results" / f"ragas-{args.tag}")
    return args


def main() -> None:
    args = parse_args()
    # RAGAS sends anonymous usage telemetry to t.explodinggradients.com from
    # inside ``agenerate``; on this network that POST/DNS hangs the async loop
    # (observed 2026-12-19: 4 calls stuck >12 min). Opt out before importing/
    # calling ragas; this also makes the run deterministic and offline.
    os.environ.setdefault("RAGAS_DO_NOT_TRACK", "true")
    if args.chroma_site_packages is None:
        args.chroma_site_packages = str(main_venv_site_packages())
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        raise
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001 - show the exact blocker for the report
        traceback.print_exc()
        raise SystemExit(1)


if __name__ == "__main__":
    main()
