"""Build the local runbook vector index.

Usage:

    python -m edap.rag.ingest                 # rebuild the default Chroma index
    python -m edap.rag.ingest --no-rebuild    # only build when empty
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from edap.rag.chunking import (
    DEFAULT_CHUNK_CHARS,
    DEFAULT_OVERLAP_CHARS,
    build_chunks,
)
from edap.rag.paths import collection_name, corpus_paths, find_repo_root, persist_dir
from edap.rag.store import VectorStore, create_store


def build_index(
    root: str | Path | None = None,
    persist_path: str | Path | None = None,
    collection: str | None = None,
    force: bool = True,
    store: VectorStore | None = None,
    corpus: tuple[str, ...] | None = None,
    backend: str | None = None,
    chunk_chars: int = DEFAULT_CHUNK_CHARS,
    overlap_chars: int = DEFAULT_OVERLAP_CHARS,
) -> dict[str, Any]:
    """Chunk the Markdown corpus, embed it and upsert into the vector store."""
    repo = Path(root).resolve() if root else find_repo_root()
    paths = tuple(corpus) if corpus else corpus_paths()
    target_persist = Path(persist_path) if persist_path else persist_dir()
    target_collection = collection or collection_name()
    chunks = build_chunks(
        repo, paths=paths, max_chars=chunk_chars, overlap=overlap_chars
    )

    if store is None:
        store = create_store(
            backend=backend,
            persist_dir=target_persist,
            collection=target_collection,
        )
    if not force and store.count() > 0:
        return {
            "status": "skipped",
            "reason": "index already populated; use force=True to rebuild",
            "existing_chunks": store.count(),
            "collection": store.collection,
            "persist_dir": str(store.persist_dir),
        }
    if force:
        store.reset()
    indexed = store.index(chunks)

    chunk_file = Path(store.persist_dir) / "chunks.jsonl"
    with chunk_file.open("w", encoding="utf-8") as handle:
        for chunk in chunks:
            handle.write(
                json.dumps(
                    {
                        "chunk_id": chunk.chunk_id,
                        "source": chunk.source,
                        "title": chunk.title,
                        "section": chunk.section,
                        "section_path": chunk.section_path,
                        "category": chunk.category,
                        "chunk_index": chunk.chunk_index,
                        "text": chunk.text,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )

    manifest: dict[str, Any] = {
        "status": "built",
        "created_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "backend": backend or "configured",
        "collection": store.collection,
        "persist_dir": str(store.persist_dir),
        "embedding": getattr(store, "embedding", None).name
        if getattr(store, "embedding", None) is not None
        else "unknown",
        "chunk_chars": chunk_chars,
        "overlap_chars": overlap_chars,
        "chunk_count": indexed,
        "categories": dict(Counter(chunk.category for chunk in chunks)),
        "sources": sorted({chunk.source for chunk in chunks}),
        "corpus_paths": list(paths),
    }
    (Path(store.persist_dir) / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Build the EDAP runbook RAG index")
    parser.add_argument("--root", default=None, help="repository root (default: auto)")
    parser.add_argument("--persist-dir", default=None, help="vector store directory")
    parser.add_argument("--collection", default=None, help="Chroma collection name")
    parser.add_argument("--corpus", default=None, help="comma-separated corpus paths")
    parser.add_argument(
        "--no-rebuild",
        action="store_true",
        help="skip when the collection already has chunks",
    )
    args = parser.parse_args()
    manifest = build_index(
        root=args.root,
        persist_path=args.persist_dir,
        collection=args.collection,
        force=not args.no_rebuild,
        corpus=tuple(item.strip() for item in args.corpus.split(","))
        if args.corpus
        else None,
    )
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
