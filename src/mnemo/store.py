"""Rebuildable Hybrid RAG SQLite store (`sqlite-vec` SIMD cosine + `FTS5` BM25 + RRF fusion)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import sqlite3
import struct
import threading
from typing import Any

from .chunker import Chunk

RRF_K = 60.0
WEIGHT_VECTOR = 1.0
WEIGHT_BM25 = 1.0
MIN_VECTOR_SIMILARITY = 0.12
FRESHNESS_HALF_LIFE_DAYS = 120.0
FRESHNESS_BONUS = 0.004

_STOPWORDS = frozenset(
    {
        "a", "an", "and", "are", "as", "at", "be", "by", "do", "for", "from", "has", "have",
        "how", "i", "in", "is", "it", "me", "my", "of", "on", "or", "should", "that", "the",
        "their", "there", "these", "this", "to", "was", "we", "what", "when", "where", "which",
        "who", "why", "will", "with", "you", "your",
    }
)
_TOKEN_RE = re.compile(r"[A-Za-z0-9_+#.-]{2,}")

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS files (
    scope TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    mtime_ns INTEGER NOT NULL,
    size_bytes INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    title TEXT NOT NULL,
    tags_json TEXT NOT NULL DEFAULT '[]',
    chunk_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (scope, rel_path)
);

CREATE TABLE IF NOT EXISTS embedding_cache (
    embed_sha256 TEXT NOT NULL,
    model TEXT NOT NULL,
    dim INTEGER NOT NULL,
    vector BLOB NOT NULL,
    PRIMARY KEY (embed_sha256, model)
);

CREATE TABLE IF NOT EXISTS chunks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scope TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    heading_path TEXT NOT NULL,
    start_line INTEGER NOT NULL,
    end_line INTEGER NOT NULL,
    text TEXT NOT NULL,
    embed_sha256 TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    vector BLOB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chunks_scope_path ON chunks(scope, rel_path);
CREATE INDEX IF NOT EXISTS idx_chunks_scope ON chunks(scope);

CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(
    chunk_id UNINDEXED,
    scope UNINDEXED,
    rel_path,
    heading_path,
    text
);
"""


def pack_f32(vec: list[float]) -> bytes:
    return struct.pack(f"<{len(vec)}f", *vec)


def unpack_f32(blob: bytes) -> tuple[float, ...]:
    count = len(blob) // 4
    return struct.unpack(f"<{count}f", blob)


def _cosine_distance_py(a_blob: bytes, b_blob: bytes) -> float:
    a = unpack_f32(a_blob)
    b = unpack_f32(b_blob)
    dot = sum(x * y for x, y in zip(a, b))
    return max(0.0, 1.0 - dot)


def _fts_tokens(query: str) -> list[str]:
    terms: list[str] = []
    seen: set[str] = set()
    for m in _TOKEN_RE.finditer(query):
        raw = m.group(0).strip(".-")
        low = raw.lower()
        if len(low) >= 2 and low not in _STOPWORDS and low not in seen:
            seen.add(low)
            terms.append(low)
    if not terms:
        for m in _TOKEN_RE.finditer(query):
            low = m.group(0).strip(".-").lower()
            if low and low not in seen:
                seen.add(low)
                terms.append(low)
    return terms[:12]


def _freshness_score(updated_at: str) -> float:
    try:
        dt = datetime.fromisoformat(updated_at.replace("Z", "+00:00"))
        age_days = max(0.0, (datetime.now(timezone.utc) - dt).total_seconds() / 86400.0)
        return math.exp(-age_days / FRESHNESS_HALF_LIFE_DAYS)
    except Exception:
        return 0.5


class HybridStore:
    """Thread-safe Hybrid Vector + BM25 FTS5 index backed by a single SQLite file."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self.sqlite_vec_enabled = False
        self._load_vector_backend()
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            self._conn.commit()

    def _load_vector_backend(self) -> None:
        try:
            import sqlite_vec

            if hasattr(self._conn, "enable_load_extension"):
                self._conn.enable_load_extension(True)
                sqlite_vec.load(self._conn)
                self._conn.enable_load_extension(False)
                self.sqlite_vec_enabled = True
                return
        except Exception:
            pass
        # Portable pure-Python UDF fallback if sqlite-vec extension is unavailable
        self._conn.create_function("vec_distance_cosine", 2, _cosine_distance_py, deterministic=True)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def get_indexed_files(self, scope: str) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT rel_path, file_sha256, mtime_ns, size_bytes FROM files WHERE scope = ?",
                (scope,),
            ).fetchall()
        return {r["rel_path"]: dict(r) for r in rows}

    def get_cached_embeddings(self, hashes: list[str], model: str) -> dict[str, bytes]:
        if not hashes:
            return {}
        unique = list(dict.fromkeys(hashes))
        out: dict[str, bytes] = {}
        with self._lock:
            # Query in batches of 200 to stay well below SQLite variable limits
            for i in range(0, len(unique), 200):
                batch = unique[i : i + 200]
                placeholders = ",".join("?" for _ in batch)
                rows = self._conn.execute(
                    f"SELECT embed_sha256, vector FROM embedding_cache WHERE model = ? AND embed_sha256 IN ({placeholders})",
                    [model, *batch],
                ).fetchall()
                for r in rows:
                    out[r["embed_sha256"]] = bytes(r["vector"])
        return out

    def save_cached_embeddings(self, items: list[tuple[str, bytes]], *, model: str, dim: int) -> None:
        if not items:
            return
        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO embedding_cache(embed_sha256, model, dim, vector) VALUES (?, ?, ?, ?)",
                [(sha, model, dim, blob) for sha, blob in items],
            )
            self._conn.commit()

    def upsert_file_chunks(
        self,
        *,
        scope: str,
        rel_path: str,
        file_sha256: str,
        mtime_ns: int,
        size_bytes: int,
        updated_at: str,
        title: str,
        tags: list[str],
        chunks: list[Chunk],
        vectors: dict[str, bytes],
    ) -> None:
        with self._lock:
            old_ids = [
                r["id"]
                for r in self._conn.execute(
                    "SELECT id FROM chunks WHERE scope = ? AND rel_path = ?", (scope, rel_path)
                ).fetchall()
            ]
            if old_ids:
                ph = ",".join("?" for _ in old_ids)
                self._conn.execute(f"DELETE FROM chunks_fts WHERE chunk_id IN ({ph})", old_ids)
                self._conn.execute(f"DELETE FROM chunks WHERE id IN ({ph})", old_ids)

            for ch in chunks:
                vec_blob = vectors[ch.embed_sha256]
                cur = self._conn.execute(
                    """
                    INSERT INTO chunks(
                        scope, rel_path, chunk_index, heading_path, start_line, end_line,
                        text, embed_sha256, updated_at, vector
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        scope,
                        rel_path,
                        ch.chunk_index,
                        ch.heading_path,
                        ch.start_line,
                        ch.end_line,
                        ch.text,
                        ch.embed_sha256,
                        updated_at,
                        vec_blob,
                    ),
                )
                cid = cur.lastrowid
                self._conn.execute(
                    "INSERT INTO chunks_fts(chunk_id, scope, rel_path, heading_path, text) VALUES (?, ?, ?, ?, ?)",
                    (cid, scope, rel_path, ch.heading_path, ch.text),
                )

            self._conn.execute(
                """
                INSERT INTO files(scope, rel_path, file_sha256, mtime_ns, size_bytes, updated_at, title, tags_json, chunk_count)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(scope, rel_path) DO UPDATE SET
                    file_sha256=excluded.file_sha256,
                    mtime_ns=excluded.mtime_ns,
                    size_bytes=excluded.size_bytes,
                    updated_at=excluded.updated_at,
                    title=excluded.title,
                    tags_json=excluded.tags_json,
                    chunk_count=excluded.chunk_count
                """,
                (
                    scope,
                    rel_path,
                    file_sha256,
                    mtime_ns,
                    size_bytes,
                    updated_at,
                    title,
                    json.dumps(tags, ensure_ascii=False),
                    len(chunks),
                ),
            )
            self._conn.commit()

    def remove_file(self, scope: str, rel_path: str) -> None:
        with self._lock:
            old_ids = [
                r["id"]
                for r in self._conn.execute(
                    "SELECT id FROM chunks WHERE scope = ? AND rel_path = ?", (scope, rel_path)
                ).fetchall()
            ]
            if old_ids:
                ph = ",".join("?" for _ in old_ids)
                self._conn.execute(f"DELETE FROM chunks_fts WHERE chunk_id IN ({ph})", old_ids)
                self._conn.execute(f"DELETE FROM chunks WHERE id IN ({ph})", old_ids)
            self._conn.execute("DELETE FROM files WHERE scope = ? AND rel_path = ?", (scope, rel_path))
            self._conn.commit()

    def stats(self, scopes: list[str] | None = None) -> dict[str, Any]:
        with self._lock:
            if scopes:
                ph = ",".join("?" for _ in scopes)
                f_cnt = self._conn.execute(f"SELECT COUNT(*) AS c FROM files WHERE scope IN ({ph})", scopes).fetchone()["c"]
                c_cnt = self._conn.execute(f"SELECT COUNT(*) AS c FROM chunks WHERE scope IN ({ph})", scopes).fetchone()["c"]
            else:
                f_cnt = self._conn.execute("SELECT COUNT(*) AS c FROM files").fetchone()["c"]
                c_cnt = self._conn.execute("SELECT COUNT(*) AS c FROM chunks").fetchone()["c"]
            by_scope = {
                r["scope"]: {"files": r["fc"], "chunks": r["cc"]}
                for r in self._conn.execute(
                    "SELECT scope, COUNT(*) AS fc, COALESCE(SUM(chunk_count), 0) AS cc FROM files GROUP BY scope"
                ).fetchall()
            }
        return {
            "files": int(f_cnt),
            "chunks": int(c_cnt),
            "by_scope": by_scope,
            "sqlite_vec_enabled": self.sqlite_vec_enabled,
        }

    def search_hybrid(
        self,
        *,
        query: str,
        query_vector: list[float],
        scopes: list[str],
        domain_prefix: str | None = None,
        top_k: int = 6,
    ) -> list[dict[str, Any]]:
        """Scope-filtered Hybrid Search combining SIMD cosine KNN + FTS5 BM25 via Reciprocal Rank Fusion."""
        if not scopes or not query.strip():
            return []
        top_k = max(1, min(int(top_k), 25))
        cand_limit = max(20, top_k * 5)
        scope_ph = ",".join("?" for _ in scopes)

        path_clause = ""
        path_params: list[Any] = []
        if domain_prefix:
            clean_pref = domain_prefix.strip().strip("/")
            if clean_pref:
                escaped = clean_pref.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
                path_clause = " AND (c.rel_path = ? OR c.rel_path LIKE ? ESCAPE '\\')"
                path_params = [clean_pref, f"{escaped}/%"]

        q_blob = pack_f32(query_vector)

        with self._lock:
            # 1. Exact Scope-Filtered Vector Search (SIMD accelerated via sqlite-vec)
            vec_rows = self._conn.execute(
                f"""
                SELECT c.id, vec_distance_cosine(c.vector, ?) AS dist
                FROM chunks c
                WHERE c.scope IN ({scope_ph}){path_clause}
                ORDER BY dist ASC
                LIMIT ?
                """,
                [q_blob, *scopes, *path_params, cand_limit],
            ).fetchall()

            # 2. Scope-Filtered Lexical Search (FTS5 BM25: AND-first, OR-fallback)
            tokens = _fts_tokens(query)
            fts_ids: list[int] = []
            seen_fts: set[int] = set()
            if tokens:
                clean_toks = [t.replace('"', "") for t in tokens if t.replace('"', "")]
                exprs = [" AND ".join(f'"{t}"*' for t in clean_toks)]
                if len(clean_toks) > 1:
                    exprs.append(" OR ".join(f'"{t}"*' for t in clean_toks))
                for expr in exprs:
                    if len(fts_ids) >= cand_limit:
                        break
                    try:
                        rows = self._conn.execute(
                            f"""
                            SELECT c.id
                            FROM chunks_fts
                            JOIN chunks c ON c.id = chunks_fts.chunk_id
                            WHERE chunks_fts MATCH ? AND c.scope IN ({scope_ph}){path_clause}
                            ORDER BY bm25(chunks_fts) ASC
                            LIMIT ?
                            """,
                            [expr, *scopes, *path_params, cand_limit],
                        ).fetchall()
                    except sqlite3.OperationalError:
                        rows = []
                    for r in rows:
                        cid = int(r["id"])
                        if cid not in seen_fts:
                            seen_fts.add(cid)
                            fts_ids.append(cid)

            # 3. Reciprocal Rank Fusion (RRF)
            rrf_scores: dict[int, float] = {}
            vec_sim_map: dict[int, float] = {}
            bm25_ranks: dict[int, int] = {}

            for rank, r in enumerate(vec_rows):
                cid = int(r["id"])
                dist = float(r["dist"]) if r["dist"] is not None else 1.0
                sim = max(0.0, 1.0 - dist)
                if sim < MIN_VECTOR_SIMILARITY and cid not in seen_fts:
                    continue
                vec_sim_map[cid] = round(sim, 4)
                rrf_scores[cid] = rrf_scores.get(cid, 0.0) + WEIGHT_VECTOR / (RRF_K + rank + 1)

            for rank, cid in enumerate(fts_ids):
                bm25_ranks[cid] = rank + 1
                rrf_scores[cid] = rrf_scores.get(cid, 0.0) + WEIGHT_BM25 / (RRF_K + rank + 1)

            if not rrf_scores:
                return []

            cand_ids = list(rrf_scores.keys())
            id_ph = ",".join("?" for _ in cand_ids)
            detail_rows = self._conn.execute(
                f"""
                SELECT c.id, c.scope, c.rel_path, c.heading_path, c.start_line, c.end_line,
                       c.text, c.updated_at, f.title
                FROM chunks c
                LEFT JOIN files f ON f.scope = c.scope AND f.rel_path = c.rel_path
                WHERE c.id IN ({id_ph})
                """,
                cand_ids,
            ).fetchall()

        by_id = {int(r["id"]): r for r in detail_rows}
        ranked: list[tuple[float, int]] = []
        for cid, base_score in rrf_scores.items():
            row = by_id.get(cid)
            if row is None:
                continue
            final_score = base_score + FRESHNESS_BONUS * _freshness_score(str(row["updated_at"]))
            ranked.append((final_score, cid))

        ranked.sort(key=lambda item: (-item[0], item[1]))

        results: list[dict[str, Any]] = []
        for score, cid in ranked[:top_k]:
            row = by_id[cid]
            text = str(row["text"])
            snippet = text if len(text) <= 600 else text[:597].rstrip() + "..."
            results.append(
                {
                    "path": f"{row['scope']}/{row['rel_path']}",
                    "scope": row["scope"],
                    "rel_path": row["rel_path"],
                    "title": row["title"] or row["rel_path"],
                    "heading_path": row["heading_path"],
                    "lines": f"L{row['start_line']}-L{row['end_line']}",
                    "start_line": int(row["start_line"]),
                    "end_line": int(row["end_line"]),
                    "score": round(score, 5),
                    "vector_similarity": vec_sim_map.get(cid),
                    "bm25_rank": bm25_ranks.get(cid),
                    "snippet": snippet,
                }
            )
        return results
