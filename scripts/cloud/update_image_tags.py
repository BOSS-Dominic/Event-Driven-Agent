#!/usr/bin/env python3
"""Rewrite the immutable image tags in an EDAP Helm values file.

Used by .github/workflows/release.yml to promote a git-SHA-tagged image build
through GitOps. Pure standard library (no PyYAML) and line-based so comments,
ordering and YAML formatting in the values files are preserved.

Only the `tag:` line of each requested image component inside the top-level
`images:` block is rewritten. Expected layout (deploy/helm/edap/values-prod.yaml
and deploy/gitops/overlays/staging/values.yaml):

    images:
      pullPolicy: Always
      gateway:
        repository: ghcr.io/boss-dominic/edap/gateway
        tag: "REPLACE_AFTER_FIRST_RELEASE"

Usage:
    python scripts/cloud/update_image_tags.py \
      --values-file deploy/helm/edap/values-prod.yaml \
      --tag sha-<40-char-sha> \
      --images gateway,aggregator,lag-exporter,tool-service,executor,fault-http,python

Exit codes: 0 = all requested tags updated (or already current), 1 = error
(missing file, missing component, no change possible).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

# Short image name (as built/pushed by the release workflow) -> Helm values key.
IMAGE_TO_KEY = {
    "gateway": "gateway",
    "aggregator": "aggregator",
    "lag-exporter": "lagExporter",
    "tool-service": "toolService",
    "executor": "executor",
    "fault-http": "faultHttp",
    "python": "python",
    "vllm": "vllm",  # not part of the edap chart; allowed for future values files
}

TAG_RE = re.compile(r'^(?P<indent> {4})tag:\s*(?P<value>.*?)\s*$')
COMPONENT_RE = re.compile(r"^ {2}(?P<name>[A-Za-z][A-Za-z0-9]*):\s*$")
TAG_VALUE_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")


def rewrite(text: str, tag: str, wanted: list[str]) -> tuple[str, dict[str, str], list[str]]:
    """Return (new_text, {key: old_tag}, missing_keys)."""
    if not TAG_VALUE_RE.match(tag):
        raise ValueError(f"refusing to write invalid image tag: {tag!r}")

    lines = text.splitlines(keepends=True)
    out: list[str] = []
    in_images = False
    current: str | None = None
    changed: dict[str, str] = {}
    wanted_keys = {IMAGE_TO_KEY[name]: name for name in wanted}

    for line in lines:
        stripped = line.rstrip("\r\n")
        newline = line[len(stripped):]

        if not in_images:
            if stripped == "images:":
                in_images = True
            out.append(line)
            continue

        # Leave the images block at the next top-level key.
        if stripped and not stripped.startswith(" ") and not stripped.startswith("#"):
            in_images = False
            current = None
            out.append(line)
            continue

        m = COMPONENT_RE.match(stripped)
        if m:
            current = m.group("name")
            out.append(line)
            continue

        m = TAG_RE.match(stripped)
        if m and current in wanted_keys:
            old = m.group("value").strip().strip('"').strip("'")
            new_line = f'{m.group("indent")}tag: "{tag}"{newline}'
            out.append(new_line)
            changed[current] = old
            continue

        out.append(line)

    missing = [key for key in wanted_keys if key not in changed]
    return "".join(out), changed, missing


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--values-file", required=True, type=Path)
    ap.add_argument("--tag", required=True, help="immutable tag to write, e.g. sha-<40 hex>")
    ap.add_argument(
        "--images",
        required=True,
        help="comma-separated image names: " + ",".join(IMAGE_TO_KEY),
    )
    ap.add_argument("--dry-run", action="store_true", help="print the diff summary only; do not write")
    args = ap.parse_args()

    names = [n.strip() for n in args.images.split(",") if n.strip()]
    unknown = [n for n in names if n not in IMAGE_TO_KEY]
    if unknown:
        print(f"error: unknown image name(s): {', '.join(unknown)}", file=sys.stderr)
        return 1
    if not names:
        print("error: --images is empty", file=sys.stderr)
        return 1

    path: Path = args.values_file
    if not path.is_file():
        print(f"error: values file not found: {path}", file=sys.stderr)
        return 1

    original = path.read_text(encoding="utf-8")
    try:
        updated, changed, missing = rewrite(original, args.tag, names)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    if missing:
        print(
            "error: component(s) not found under images: in "
            f"{path}: {', '.join(missing)}",
            file=sys.stderr,
        )
        return 1

    if updated == original:
        print(f"{path}: already at {args.tag} for {len(changed)} image(s); nothing to do")
        return 0

    if args.dry_run:
        for key, old in changed.items():
            print(f"would update {key}: {old} -> {args.tag}")
        print(f"dry-run: {path} not written")
        return 0

    path.write_text(updated, encoding="utf-8", newline="\n")
    for key, old in changed.items():
        print(f"updated {path}: {key}: {old} -> {args.tag}")
    print(f"done: {len(changed)} tag(s) updated in {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
