"""Pure tests for Markdown chunking (no embedding model needed)."""
from __future__ import annotations

import itertools
from pathlib import Path

from edap.rag.chunking import (
    build_chunks,
    parse_markdown,
    split_text,
)


def test_parse_markdown_keeps_heading_path_and_ignores_code_fences():
    text = """# Doc Title

Intro paragraph.

## Variant A

Evidence line.

```bash
# this is a shell comment, not a heading
echo hi
```

### Resolution

Do the thing.
"""
    sections = parse_markdown(text)
    assert [section.section for section in sections] == [
        "Doc Title",
        "Variant A",
        "Resolution",
    ]
    assert sections[0].section_path == "Doc Title"
    assert sections[1].section_path == "Doc Title > Variant A"
    assert sections[2].section_path == "Doc Title > Variant A > Resolution"
    assert "# this is a shell comment" in sections[1].body


def test_split_text_bounds_and_overlap():
    text = "\n\n".join(
        f"Paragraph {i}: " + ("word " * 60) for i in range(8)
    )
    chunks = split_text(text, max_chars=400, overlap=80)
    assert len(chunks) > 1
    assert all(len(chunk) <= 400 for chunk in chunks)
    # Each boundary should share content from the previous chunk's tail.
    for previous, current in itertools.pairwise(chunks):
        tail = previous[-40:]
        assert tail[:20] in current or current[:20] in previous


def test_build_chunks_from_temp_corpus(tmp_path: Path):
    root = tmp_path
    (root / "runbooks" / "kubernetes").mkdir(parents=True)
    (root / "runbooks" / "kubernetes" / "pod.md").write_text(
        "# Pod Runbook\n\n## Evidence\n\nFailedScheduling Insufficient cpu.\n",
        encoding="utf-8",
    )
    (root / "reports").mkdir()
    (root / "reports" / "bench.md").write_text(
        "# Benchmark\n\n## Results\n\n46 QPS at concurrency 32.\n",
        encoding="utf-8",
    )
    chunks = build_chunks(root, paths=("runbooks", "reports"))
    assert len(chunks) == 2
    by_source = {chunk.source: chunk for chunk in chunks}
    assert by_source["runbooks/kubernetes/pod.md"].category == "kubernetes"
    assert by_source["reports/bench.md"].category == "reports"
    # Deterministic ids across calls.
    again = build_chunks(root, paths=("runbooks", "reports"))
    assert [chunk.chunk_id for chunk in chunks] == [chunk.chunk_id for chunk in again]
