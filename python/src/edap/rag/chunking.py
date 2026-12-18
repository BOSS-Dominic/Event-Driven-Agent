"""Markdown-aware chunking for the EDAP runbook corpus.

Chunks are cut by Markdown headings (the structure of technical docs), with a
bounded size and overlap only when a section is longer than the window. Each
chunk keeps its source path, heading, full heading path and category so a
citation can point at ``file#section``.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

DEFAULT_CORPUS_PATHS = ("runbooks", "reports", "docs/architecture.md")
DEFAULT_CHUNK_CHARS = 800
DEFAULT_OVERLAP_CHARS = 120

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+?)\s*#*\s*$")


@dataclass(frozen=True)
class Section:
    title: str
    section: str
    section_path: str
    body: str


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    source: str
    title: str
    section: str
    section_path: str
    category: str
    chunk_index: int
    text: str


def split_text(
    text: str,
    max_chars: int = DEFAULT_CHUNK_CHARS,
    overlap: int = DEFAULT_OVERLAP_CHARS,
) -> list[str]:
    """Split one section body into bounded, overlapping chunks.

    Boundaries prefer paragraphs, newlines, sentences and spaces so a chunk
    rarely cuts a word. Overlap is applied between consecutive chunks. A
    section shorter than ``max_chars`` is returned unchanged.
    """
    text = text.strip()
    if not text:
        return []
    if len(text) <= max_chars:
        return [text]
    if overlap >= max_chars:
        raise ValueError("overlap must be smaller than max_chars")
    chunks: list[str] = []
    start = 0
    length = len(text)
    while start < length:
        end = min(start + max_chars, length)
        if end < length:
            window_start = start + max(int(max_chars * 0.6), 1)
            best = -1
            for separator in ("\n\n", "\n", ". ", "! ", "? ", "; ", ", ", " "):
                found = text.rfind(separator, window_start, end)
                if found != -1:
                    candidate = found + len(separator)
                    best = max(best, candidate)
            if best != -1:
                end = best
        piece = text[start:end].strip()
        if piece:
            chunks.append(piece)
        if end >= length:
            break
        next_start = max(end - overlap, start + 1)
        # Do not begin a chunk in the middle of a word when avoidable.
        while (
            next_start < end - 1
            and text[next_start - 1].isalnum()
            and text[next_start].isalnum()
        ):
            next_start += 1
        start = next_start
    return chunks


def parse_markdown(text: str, fallback_title: str = "") -> list[Section]:
    """Parse Markdown into heading-scoped sections, ignoring headings in code fences."""
    lines = text.splitlines()
    title = ""
    stack: list[tuple[int, str]] = []
    current_body: list[str] = []
    sections: list[Section] = []
    in_fence = False

    def flush() -> None:
        body = "\n".join(current_body).strip()
        if not body:
            return
        section_path = " > ".join(heading for _, heading in stack) or title
        section = stack[-1][1] if stack else (title or fallback_title)
        sections.append(
            Section(
                title=title or fallback_title,
                section=section,
                section_path=section_path,
                body=body,
            )
        )

    for line in lines:
        stripped = line.lstrip()
        if stripped.startswith(("```", "~~~")):
            in_fence = not in_fence
            current_body.append(line)
            continue
        match = None if in_fence else _HEADING_RE.match(line)
        if match:
            flush()
            current_body = []
            level = len(match.group(1))
            heading = match.group(2).strip()
            while stack and stack[-1][0] >= level:
                stack.pop()
            stack.append((level, heading))
            if level == 1 and not title:
                title = heading
        else:
            current_body.append(line)
    flush()
    return sections


def _category_for(relative: Path) -> str:
    parts = relative.parts
    if len(parts) >= 3 and parts[0] == "runbooks":
        return parts[1]
    if parts and parts[0] == "reports":
        return "reports"
    if parts and parts[0] == "docs":
        return "docs"
    return "general"


def iter_corpus_files(root: Path, paths: Iterable[str] = DEFAULT_CORPUS_PATHS) -> list[Path]:
    files: list[Path] = []
    for entry in paths:
        target = root / entry
        if target.is_file() and target.suffix.lower() == ".md":
            files.append(target)
        elif target.is_dir():
            files.extend(
                path
                for path in sorted(target.rglob("*.md"))
                if path.is_file() and not path.name.startswith(".")
            )
    # Preserve deterministic order and drop duplicates.
    seen: set[Path] = set()
    unique: list[Path] = []
    for path in files:
        resolved = path.resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique.append(path)
    return unique


def build_chunks(
    root: Path,
    paths: Iterable[str] = DEFAULT_CORPUS_PATHS,
    max_chars: int = DEFAULT_CHUNK_CHARS,
    overlap: int = DEFAULT_OVERLAP_CHARS,
) -> list[Chunk]:
    """Read the corpus and return deterministic chunks ready for embedding."""
    root = root.resolve()
    chunks: list[Chunk] = []
    for path in iter_corpus_files(root, paths):
        relative = path.resolve().relative_to(root)
        source = relative.as_posix()
        text = path.read_text(encoding="utf-8")
        sections = parse_markdown(text, fallback_title=path.stem)
        chunk_index = 0
        for section in sections:
            for piece in split_text(section.body, max_chars=max_chars, overlap=overlap):
                digest = hashlib.sha1(
                    f"{source}|{section.section_path}|{chunk_index}|{piece}".encode()
                ).hexdigest()[:16]
                chunks.append(
                    Chunk(
                        chunk_id=digest,
                        source=source,
                        title=section.title,
                        section=section.section,
                        section_path=section.section_path,
                        category=_category_for(relative),
                        chunk_index=chunk_index,
                        text=piece,
                    )
                )
                chunk_index += 1
    return chunks


def embedding_text(chunk: Chunk) -> str:
    """Section context + body, used for the embedding vector only."""
    return f"{chunk.title} — {chunk.section_path}\n\n{chunk.text}"
