"""Incremental vault scanner and Hybrid RAG indexer with SHA-256 chunk embedding cache."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from pathlib import Path
import time
from typing import Any

from .chunker import INDEXABLE_EXTS, INDEXABLE_TEXT_EXTS, chunk_markdown_text, extract_pdf_chunks, extract_title_and_tags
from .config import VALID_SCOPES, ServerConfig, normalize_scope
from .embedder import Embedder
from .store import HybridStore, pack_f32


def _iter_vault_files(scope_dir: Path) -> list[Path]:
    if not scope_dir.is_dir():
        return []
    root = scope_dir.resolve()
    found: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not path.is_file():
            continue
        rel = path.resolve().relative_to(root)
        if any(part.startswith(".") for part in rel.parts):
            continue
        if path.suffix.lower() not in INDEXABLE_EXTS:
            continue
        found.append(path)
    return found


class VaultIndexer:
    """Incrementally indexes plain Markdown/text/PDF files across scopes."""

    def __init__(self, *, config: ServerConfig, store: HybridStore, embedder: Embedder) -> None:
        self.config = config
        self.store = store
        self.embedder = embedder

    def index_scopes(self, scopes: list[str] | None = None) -> dict[str, Any]:
        t0 = time.perf_counter()
        target_scopes = [normalize_scope(s) for s in (scopes or VALID_SCOPES)]
        summary: dict[str, Any] = {
            "scopes": target_scopes,
            "files_indexed": 0,
            "files_unchanged": 0,
            "files_removed": 0,
            "chunks_embedded_new": 0,
            "chunks_reused_cached": 0,
        }

        for scope in target_scopes:
            scope_dir = self.config.vault_dir / scope
            scope_dir.mkdir(parents=True, exist_ok=True)
            existing = self.store.get_indexed_files(scope)
            seen_rels: set[str] = set()

            for abs_path in _iter_vault_files(scope_dir):
                rel_path = abs_path.resolve().relative_to(scope_dir.resolve()).as_posix()
                seen_rels.add(rel_path)
                st = abs_path.stat()
                prior = existing.get(rel_path)

                # Fast-path stat skip when mtime_ns and size match
                if prior and int(prior["mtime_ns"]) == st.st_mtime_ns and int(prior["size_bytes"]) == st.st_size:
                    summary["files_unchanged"] += 1
                    continue

                raw_bytes = abs_path.read_bytes()
                file_sha = hashlib.sha256(raw_bytes).hexdigest()
                if prior and prior["file_sha256"] == file_sha:
                    summary["files_unchanged"] += 1
                    continue

                updated_at = datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                ext = abs_path.suffix.lower()
                if ext == ".pdf":
                    title, chunks = extract_pdf_chunks(scope=scope, rel_path=rel_path, pdf_path=abs_path)
                    tags: list[str] = ["pdf"]
                elif ext in INDEXABLE_TEXT_EXTS:
                    raw_text = raw_bytes.decode("utf-8", errors="replace")
                    title, tags = extract_title_and_tags(rel_path, raw_text)
                    chunks = chunk_markdown_text(scope=scope, rel_path=rel_path, raw_text=raw_text)
                else:
                    continue

                hashes = [c.embed_sha256 for c in chunks]
                cached_vecs = self.store.get_cached_embeddings(hashes, self.embedder.model_name)
                summary["chunks_reused_cached"] += len([h for h in hashes if h in cached_vecs])

                missing_chunks = []
                seen_missing: set[str] = set()
                for c in chunks:
                    if c.embed_sha256 not in cached_vecs and c.embed_sha256 not in seen_missing:
                        seen_missing.add(c.embed_sha256)
                        missing_chunks.append(c)

                if missing_chunks:
                    embedded = self.embedder.embed_documents([c.embed_input for c in missing_chunks])
                    new_cache_entries: list[tuple[str, bytes]] = []
                    for c, vec in zip(missing_chunks, embedded):
                        blob = pack_f32(vec)
                        cached_vecs[c.embed_sha256] = blob
                        new_cache_entries.append((c.embed_sha256, blob))
                    self.store.save_cached_embeddings(
                        new_cache_entries, model=self.embedder.model_name, dim=self.embedder.dim
                    )
                    summary["chunks_embedded_new"] += len(new_cache_entries)

                self.store.upsert_file_chunks(
                    scope=scope,
                    rel_path=rel_path,
                    file_sha256=file_sha,
                    mtime_ns=st.st_mtime_ns,
                    size_bytes=st.st_size,
                    updated_at=updated_at,
                    title=title,
                    tags=tags,
                    chunks=chunks,
                    vectors=cached_vecs,
                )
                summary["files_indexed"] += 1

            for old_rel in set(existing.keys()) - seen_rels:
                self.store.remove_file(scope, old_rel)
                summary["files_removed"] += 1

        summary["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
        return summary
