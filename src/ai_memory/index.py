"""Rebuildable SQLite WAL + FTS5 search, relationship, and operational index."""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

from .catalog import (
    CATALOG_SCHEMA_VERSION,
    EXCERPT_VERSION,
    derive_relative_folder,
    extract_short_description,
    extract_tags,
    project_ordinary_note,
)
from .config import MemoryConfig
from .frontmatter import content_hash, parse_markdown
from .ids import utc_now_iso
from .scopes import AreaRegistry

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS records (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    record_type TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    project_id TEXT,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    origin TEXT,
    revision INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    archived INTEGER NOT NULL DEFAULT 0,
    recorded_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    metadata_json TEXT NOT NULL,
    body_text TEXT NOT NULL,
    short_description TEXT NOT NULL DEFAULT '',
    folder TEXT,
    tags_json TEXT NOT NULL DEFAULT '[]',
    excerpt_version TEXT NOT NULL DEFAULT '',
    source_key TEXT
);

CREATE INDEX IF NOT EXISTS idx_records_scope ON records(scope_id);
CREATE INDEX IF NOT EXISTS idx_records_kind_status ON records(kind, status, archived);
CREATE INDEX IF NOT EXISTS idx_records_scope_arch_upd ON records(scope_id, archived, updated_at DESC, id ASC);
CREATE INDEX IF NOT EXISTS idx_records_scope_proj_arch_upd ON records(scope_id, project_id, archived, updated_at DESC, id ASC);
CREATE INDEX IF NOT EXISTS idx_records_scope_kind_status_upd ON records(scope_id, kind, status, archived, updated_at DESC, id ASC);

CREATE VIRTUAL TABLE IF NOT EXISTS records_fts USING fts5(
    id UNINDEXED,
    title,
    body_text,
    scope_id UNINDEXED
);

CREATE TABLE IF NOT EXISTS vault_notes (
    note_path TEXT PRIMARY KEY,
    scope_id TEXT NOT NULL,
    project_id TEXT,
    folder TEXT,
    title TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    short_description TEXT NOT NULL DEFAULT '',
    tags_json TEXT NOT NULL DEFAULT '[]',
    links_json TEXT NOT NULL DEFAULT '[]',
    content_hash TEXT NOT NULL,
    excerpt_version TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_vault_notes_scope_folder_upd ON vault_notes(scope_id, folder, updated_at DESC, note_path ASC);

CREATE VIRTUAL TABLE IF NOT EXISTS vault_notes_fts USING fts5(
    note_path UNINDEXED,
    title,
    short_description,
    tags_text,
    scope_id UNINDEXED
);

CREATE TABLE IF NOT EXISTS catalog_cursors (
    cursor_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    context_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    scope_hash TEXT NOT NULL,
    project_id TEXT,
    filter_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    issued_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_catalog_cursors_expires ON catalog_cursors(expires_at);

CREATE TABLE IF NOT EXISTS relations (
    source_id TEXT NOT NULL,
    rel_type TEXT NOT NULL,
    target_id TEXT NOT NULL,
    PRIMARY KEY (source_id, rel_type, target_id)
);

CREATE INDEX IF NOT EXISTS idx_relations_target ON relations(target_id);

CREATE TABLE IF NOT EXISTS record_sources (
    record_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    PRIMARY KEY (record_id, source_id)
);

CREATE INDEX IF NOT EXISTS idx_record_sources_source ON record_sources(source_id);

CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    session_id TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    source_event_id TEXT,
    sequence INTEGER NOT NULL,
    speaker TEXT NOT NULL,
    event_type TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    file_path TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_dedup
    ON events(client_id, source_event_id)
    WHERE source_event_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS idempotency_receipts (
    client_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    operation TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    scope_id TEXT,
    response_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (client_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS contexts (
    context_id TEXT PRIMARY KEY,
    client_id TEXT NOT NULL,
    allowed_scopes_json TEXT NOT NULL,
    purpose TEXT NOT NULL,
    project_id TEXT,
    policy_version TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tombstones (
    record_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    fingerprints_json TEXT NOT NULL,
    forgotten_at TEXT NOT NULL,
    reason TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    job_id TEXT PRIMARY KEY,
    job_type TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    lease_until TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS operation_metrics (
    metric_id TEXT PRIMARY KEY,
    recorded_at TEXT NOT NULL,
    operation TEXT NOT NULL,
    client_id TEXT NOT NULL,
    scope_ids_json TEXT NOT NULL,
    elapsed_ms REAL NOT NULL,
    request_bytes INTEGER NOT NULL,
    response_bytes INTEGER NOT NULL,
    result_count INTEGER,
    evidence_chars INTEGER,
    truncated INTEGER NOT NULL DEFAULT 0,
    estimated_response_tokens INTEGER NOT NULL,
    provider TEXT,
    model TEXT,
    provider_input_tokens INTEGER,
    provider_output_tokens INTEGER,
    provider_total_tokens INTEGER,
    provider_cache_tokens INTEGER,
    provider_latency_ms REAL,
    outcome TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metrics_recorded_op ON operation_metrics(recorded_at, operation);
CREATE INDEX IF NOT EXISTS idx_metrics_client_recorded ON operation_metrics(client_id, recorded_at);

CREATE TABLE IF NOT EXISTS operation_metrics_daily (
    day TEXT NOT NULL,
    operation TEXT NOT NULL,
    call_count INTEGER NOT NULL DEFAULT 0,
    ok_count INTEGER NOT NULL DEFAULT 0,
    error_count INTEGER NOT NULL DEFAULT 0,
    provider_error_count INTEGER NOT NULL DEFAULT 0,
    total_elapsed_ms REAL NOT NULL DEFAULT 0.0,
    total_request_bytes INTEGER NOT NULL DEFAULT 0,
    total_response_bytes INTEGER NOT NULL DEFAULT 0,
    total_estimated_response_tokens INTEGER NOT NULL DEFAULT 0,
    truncated_count INTEGER NOT NULL DEFAULT 0,
    gemini_calls INTEGER NOT NULL DEFAULT 0,
    provider_input_tokens INTEGER NOT NULL DEFAULT 0,
    provider_output_tokens INTEGER NOT NULL DEFAULT 0,
    provider_total_tokens INTEGER NOT NULL DEFAULT 0,
    provider_cache_tokens INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (day, operation)
);
"""


class MemoryIndex:
    """Thread-safe SQLite WAL + FTS5 index."""

    def __init__(self, config: MemoryConfig) -> None:
        self._config = config
        self._config.runtime_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(config.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            # Lightweight migration for existing DBs missing scope_id on idempotency_receipts (F08)
            cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(idempotency_receipts)").fetchall()}
            if "scope_id" not in cols:
                self._conn.execute("ALTER TABLE idempotency_receipts ADD COLUMN scope_id TEXT")
            # Additive catalog columns migration on records (non-destructive, rollback-safe)
            rec_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(records)").fetchall()}
            if "short_description" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN short_description TEXT NOT NULL DEFAULT ''")
            if "folder" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN folder TEXT")
            if "tags_json" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]'")
            if "excerpt_version" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN excerpt_version TEXT NOT NULL DEFAULT ''")
            if "source_key" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN source_key TEXT")
            if "domain_id" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN domain_id TEXT")
            if "content_version" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN content_version INTEGER NOT NULL DEFAULT 1")
            if "write_version" not in rec_cols:
                self._conn.execute("ALTER TABLE records ADD COLUMN write_version INTEGER NOT NULL DEFAULT 1")
            job_cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(jobs)").fetchall()}
            if "next_attempt_at" not in job_cols:
                self._conn.execute("ALTER TABLE jobs ADD COLUMN next_attempt_at TEXT")
            self._conn.execute(
                """
                CREATE UNIQUE INDEX IF NOT EXISTS idx_records_v2_source_key
                ON records(scope_id, domain_id, source_key)
                WHERE kind = 'document' AND domain_id IS NOT NULL AND source_key IS NOT NULL AND archived = 0
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_records_scope_source_key
                ON records(scope_id, source_key)
                WHERE kind = 'document' AND source_key IS NOT NULL AND archived = 0
                """
            )
            self._conn.commit()
            self._ensure_catalog_backfill()

    def _ensure_catalog_backfill(self) -> None:
        """Deterministically backfill catalog projection columns when schema/excerpt version advances."""
        cur_schema = self.get_meta("catalog_schema_version")
        cur_excerpt = self.get_meta("excerpt_version")
        if cur_schema == CATALOG_SCHEMA_VERSION and cur_excerpt == EXCERPT_VERSION:
            return
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, kind, file_path, metadata_json, body_text FROM records WHERE excerpt_version != ?",
                (EXCERPT_VERSION,),
            ).fetchall()
            for row in rows:
                try:
                    meta = json.loads(row["metadata_json"])
                except Exception:
                    meta = {}
                short_desc, _ = extract_short_description(row["body_text"], kind=row["kind"], metadata=meta)
                tags = extract_tags(meta)
                folder = derive_relative_folder(self._config.vault_dir, Path(row["file_path"]))
                self._conn.execute(
                    """
                    UPDATE records
                    SET short_description = ?, folder = ?, tags_json = ?, excerpt_version = ?
                    WHERE id = ?
                    """,
                    (short_desc, folder, json.dumps(tags, ensure_ascii=False), EXCERPT_VERSION, row["id"]),
                )
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES ('catalog_schema_version', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (CATALOG_SCHEMA_VERSION,),
            )
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES ('excerpt_version', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (EXCERPT_VERSION,),
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # -- Meta helpers ---------------------------------------------------------

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO meta(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )
            self._conn.commit()

    def get_meta(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else None

    # -- Record indexing ------------------------------------------------------

    def upsert_record(
        self,
        *,
        record_id: str,
        kind: str,
        meta: dict[str, Any],
        body: str,
        file_path: Path,
        raw_hash: str,
    ) -> None:
        short_desc, _ = extract_short_description(body, kind=kind, metadata=meta)
        tags = extract_tags(meta)
        folder = derive_relative_folder(self._config.vault_dir, file_path)
        source_key = meta.get("source_key") if isinstance(meta.get("source_key"), str) and meta.get("source_key").strip() else None
        domain_id = meta.get("domain_id") if isinstance(meta.get("domain_id"), str) and meta.get("domain_id").strip() else None
        content_version = int(meta.get("content_version") or 1)
        write_version = int(meta.get("write_version") or 1)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO records(
                    id, kind, record_type, scope_id, project_id, title, status, origin,
                    revision, file_path, content_hash, archived, recorded_at, updated_at,
                    metadata_json, body_text, short_description, folder, tags_json, excerpt_version,
                    source_key, domain_id, content_version, write_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    kind=excluded.kind,
                    record_type=excluded.record_type,
                    scope_id=excluded.scope_id,
                    project_id=excluded.project_id,
                    title=excluded.title,
                    status=excluded.status,
                    origin=excluded.origin,
                    revision=excluded.revision,
                    file_path=excluded.file_path,
                    content_hash=excluded.content_hash,
                    archived=excluded.archived,
                    recorded_at=excluded.recorded_at,
                    updated_at=excluded.updated_at,
                    metadata_json=excluded.metadata_json,
                    body_text=excluded.body_text,
                    short_description=excluded.short_description,
                    folder=excluded.folder,
                    tags_json=excluded.tags_json,
                    excerpt_version=excluded.excerpt_version,
                    source_key=excluded.source_key,
                    domain_id=excluded.domain_id,
                    content_version=excluded.content_version,
                    write_version=excluded.write_version
                """,
                (
                    record_id,
                    kind,
                    str(meta.get("type", kind)),
                    str(meta["scope_id"]),
                    meta.get("project_id"),
                    str(meta.get("title", record_id)),
                    str(meta.get("status", "current")),
                    meta.get("origin"),
                    int(meta.get("revision", 1)),
                    str(file_path),
                    raw_hash,
                    1 if meta.get("archived") else 0,
                    str(meta.get("recorded_at") or meta.get("started_at") or meta.get("acquired_at") or utc_now_iso()),
                    str(meta.get("updated_at") or meta.get("started_at") or meta.get("acquired_at") or utc_now_iso()),
                    json.dumps(meta, ensure_ascii=False),
                    body,
                    short_desc,
                    folder,
                    json.dumps(tags, ensure_ascii=False),
                    EXCERPT_VERSION,
                    source_key,
                    domain_id,
                    content_version,
                    write_version,
                ),
            )
            self._conn.execute("DELETE FROM records_fts WHERE id = ?", (record_id,))
            self._conn.execute(
                "INSERT INTO records_fts(id, title, body_text, scope_id) VALUES (?, ?, ?, ?)",
                (record_id, str(meta.get("title", "")), body, str(meta["scope_id"])),
            )
            self._conn.execute("DELETE FROM relations WHERE source_id = ?", (record_id,))
            for rel in meta.get("relations", []) or []:
                if isinstance(rel, dict) and rel.get("type") and rel.get("target_id"):
                    self._conn.execute(
                        "INSERT OR IGNORE INTO relations(source_id, rel_type, target_id) VALUES (?, ?, ?)",
                        (record_id, rel["type"], rel["target_id"]),
                    )
            self._conn.execute("DELETE FROM record_sources WHERE record_id = ?", (record_id,))
            for src in meta.get("sources", []) or []:
                if isinstance(src, dict) and src.get("record_id"):
                    self._conn.execute(
                        "INSERT OR IGNORE INTO record_sources(record_id, source_id) VALUES (?, ?)",
                        (record_id, str(src["record_id"])),
                    )
            self.set_meta("index_updated_at", utc_now_iso())
            self._conn.commit()

    def delete_record(self, record_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM records WHERE id = ?", (record_id,))
            self._conn.execute("DELETE FROM records_fts WHERE id = ?", (record_id,))
            self._conn.execute("DELETE FROM relations WHERE source_id = ? OR target_id = ?", (record_id, record_id))
            self._conn.execute("DELETE FROM record_sources WHERE record_id = ? OR source_id = ?", (record_id, record_id))
            self._conn.commit()

    def list_records_citing(self, source_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT r.* FROM record_sources rs
                JOIN records r ON r.id = rs.record_id
                WHERE rs.source_id = ?
                """,
                (source_id,),
            ).fetchall()
        return [self._row_to_record(r) for r in rows]

    def get_record(self, record_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM records WHERE id = ?", (record_id,)).fetchone()
            if not row:
                return None
            return self._row_to_record(row)

    def find_document_by_source_key(self, scope_id: str, source_key: str) -> dict[str, Any] | None:
        """Find an active (non-archived) legacy document uniquely by (scope_id, source_key)."""
        with self._lock:
            row = self._conn.execute(
                """
                SELECT * FROM records
                WHERE kind = 'document' AND lower(scope_id) = lower(?) AND source_key = ? AND archived = 0
                ORDER BY (domain_id IS NOT NULL) ASC, updated_at DESC
                LIMIT 1
                """,
                (scope_id, source_key),
            ).fetchone()
            if not row:
                return None
            return self._row_to_record(row)

    def find_document_by_domain_source_key(
        self, scope_id: str, domain_id: str, source_key: str, *, include_archived: bool = False
    ) -> dict[str, Any] | None:
        """Find a v2 document uniquely by (scope_id, domain_id, source_key)."""
        arch_clause = "" if include_archived else " AND archived = 0"
        with self._lock:
            row = self._conn.execute(
                f"""
                SELECT * FROM records
                WHERE kind = 'document' AND lower(scope_id) = lower(?) AND domain_id = ? AND source_key = ?{arch_clause}
                ORDER BY archived ASC, updated_at DESC
                LIMIT 1
                """,
                (scope_id, domain_id, source_key),
            ).fetchone()
            if not row:
                return None
            return self._row_to_record(row)

    def list_records(
        self,
        *,
        kind: str | None = None,
        scopes: list[str] | None = None,
        include_archived: bool = False,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if kind:
            clauses.append("kind = ?")
            params.append(kind)
        if not include_archived:
            clauses.append("archived = 0")
        if status:
            clauses.append("status = ?")
            params.append(status)

        sql = "SELECT * FROM records"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY updated_at DESC"

        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        results = [self._row_to_record(r) for r in rows]
        if scopes is not None:
            results = [r for r in results if scope_permitted(r["scope_id"], scopes)]
        return results

    @staticmethod
    def _scope_sql_clause(permitted_scopes: list[str], col: str = "r.scope_id") -> tuple[str | None, list[Any]]:
        """Build a SQL scope predicate with escaped LIKE wildcards (R16, F03)."""
        norm_scopes = [s.strip().lower() for s in permitted_scopes if s.strip()]
        if not norm_scopes:
            return "1 = 0", []
        if "*" in norm_scopes:
            return None, []
        scope_parts: list[str] = []
        params: list[Any] = []
        for s in norm_scopes:
            escaped = s.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            scope_parts.append(f"(lower({col}) = ? OR lower({col}) LIKE ? ESCAPE '\\')")
            params.extend([s, f"{escaped}/%"])
        return "(" + " OR ".join(scope_parts) + ")", params

    def search_records(
        self,
        *,
        query: str,
        permitted_scopes: list[str],
        kind: str | None = None,
        project_id: str | None = None,
        include_archived: bool = False,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """Scoped FTS5 search: scope, kind, project, and archive predicates are enforced in SQL BEFORE LIMIT (R16)."""
        if not permitted_scopes:
            return []

        where_clauses: list[str] = []
        params: list[Any] = []

        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="r.scope_id")
        if scope_sql:
            where_clauses.append(scope_sql)
            params.extend(scope_params)

        if kind:
            where_clauses.append("r.kind = ?")
            params.append(kind)
        if project_id:
            where_clauses.append("r.project_id = ?")
            params.append(project_id)
        if not include_archived:
            where_clauses.append("r.archived = 0")

        clean_q = query.strip()
        with self._lock:
            if clean_q:
                tokens = [t.replace('"', "") for t in clean_q.split() if t.replace('"', "")]
                fts_expr = " AND ".join(f'"{t}"*' for t in tokens) if tokens else '""'
                sql_where = " AND ".join(["records_fts MATCH ?"] + where_clauses)
                try:
                    rows = self._conn.execute(
                        f"""
                        SELECT r.*, snippet(records_fts, 2, '[', ']', '...', 24) AS excerpt
                        FROM records_fts
                        JOIN records r ON r.id = records_fts.id
                        WHERE {sql_where}
                        ORDER BY bm25(records_fts)
                        LIMIT ?
                        """,
                        [fts_expr, *params, limit],
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
            else:
                sql_where = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""
                rows = self._conn.execute(
                    f"""
                    SELECT r.*, substr(r.body_text, 1, 200) AS excerpt
                    FROM records r
                    {sql_where}
                    ORDER BY r.updated_at DESC
                    LIMIT ?
                    """,
                    [*params, limit],
                ).fetchall()

        out: list[dict[str, Any]] = []
        for row in rows:
            rec = self._row_to_record(row)
            rec["excerpt"] = row["excerpt"]
            out.append(rec)
        return out

    def search_records_for_answer(
        self,
        *,
        terms: list[str],
        permitted_scopes: list[str],
        kinds: list[str] | None = None,
        project_id: str | None = None,
        include_archived: bool = False,
        limit: int = 6,
    ) -> list[dict[str, Any]]:
        """
        Scope-first SQLite FTS5 search for answer_memory supporting multiple kinds and
        AND-first / OR-fallback lexical matching ordered by BM25.
        """
        if not permitted_scopes or not terms:
            return []

        where_clauses: list[str] = []
        params: list[Any] = []

        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="r.scope_id")
        if scope_sql:
            where_clauses.append(scope_sql)
            params.extend(scope_params)

        if kinds:
            placeholders = ", ".join("?" for _ in kinds)
            where_clauses.append(f"r.kind IN ({placeholders})")
            params.extend(kinds)
        if project_id:
            where_clauses.append("r.project_id = ?")
            params.append(project_id)
        if not include_archived:
            where_clauses.append("r.archived = 0")

        clean_tokens = [t.replace('"', "").strip() for t in terms if t.replace('"', "").strip()]
        if not clean_tokens:
            return []

        seen_ids: set[str] = set()
        results: list[dict[str, Any]] = []

        exprs = [" AND ".join(f'"{t}"*' for t in clean_tokens)]
        if len(clean_tokens) > 1:
            exprs.append(" OR ".join(f'"{t}"*' for t in clean_tokens))

        with self._lock:
            for fts_expr in exprs:
                if len(results) >= limit:
                    break
                sql_where = " AND ".join(["records_fts MATCH ?"] + where_clauses)
                try:
                    rows = self._conn.execute(
                        f"""
                        SELECT r.*, snippet(records_fts, 2, '[', ']', '...', 24) AS excerpt,
                               bm25(records_fts) AS bm25_score
                        FROM records_fts
                        JOIN records r ON r.id = records_fts.id
                        WHERE {sql_where}
                        ORDER BY bm25(records_fts), r.updated_at DESC, r.id ASC
                        LIMIT ?
                        """,
                        [fts_expr, *params, limit],
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
                for row in rows:
                    rid = row["id"]
                    if rid in seen_ids:
                        continue
                    seen_ids.add(rid)
                    rec = self._row_to_record(row)
                    rec["excerpt"] = row["excerpt"]
                    rec["bm25_score"] = row["bm25_score"]
                    results.append(rec)
                    if len(results) >= limit:
                        break
        return results

    def get_relations(self, record_id: str) -> list[dict[str, str]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT source_id, rel_type, target_id FROM relations WHERE source_id = ? OR target_id = ?",
                (record_id, record_id),
            ).fetchall()
            return [dict(r) for r in rows]

    def _area_folders_map(self) -> dict[str, str]:
        areas = AreaRegistry(self._config).list_areas()
        return {str(cfg["folder"]): slug for slug, cfg in areas.items() if cfg.get("folder")}

    def upsert_vault_note(self, note: dict[str, Any]) -> None:
        tags = note.get("tags") or []
        links = note.get("links") or []
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO vault_notes(
                    note_path, scope_id, project_id, folder, title, updated_at,
                    short_description, tags_json, links_json, content_hash, excerpt_version
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(note_path) DO UPDATE SET
                    scope_id=excluded.scope_id,
                    project_id=excluded.project_id,
                    folder=excluded.folder,
                    title=excluded.title,
                    updated_at=excluded.updated_at,
                    short_description=excluded.short_description,
                    tags_json=excluded.tags_json,
                    links_json=excluded.links_json,
                    content_hash=excluded.content_hash,
                    excerpt_version=excluded.excerpt_version
                """,
                (
                    note["note_path"],
                    note["scope_id"],
                    note.get("project_id"),
                    note.get("folder"),
                    note["title"],
                    note["updated_at"],
                    note.get("short_description", ""),
                    json.dumps(tags, ensure_ascii=False),
                    json.dumps(links, ensure_ascii=False),
                    note["content_hash"],
                    EXCERPT_VERSION,
                ),
            )
            self._conn.execute("DELETE FROM vault_notes_fts WHERE note_path = ?", (note["note_path"],))
            self._conn.execute(
                "INSERT INTO vault_notes_fts(note_path, title, short_description, tags_text, scope_id) VALUES (?, ?, ?, ?, ?)",
                (
                    note["note_path"],
                    note["title"],
                    note.get("short_description", ""),
                    " ".join(tags),
                    note["scope_id"],
                ),
            )
            self._conn.commit()

    def delete_vault_note(self, note_path: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM vault_notes WHERE note_path = ?", (note_path,))
            self._conn.execute("DELETE FROM vault_notes_fts WHERE note_path = ?", (note_path,))
            self._conn.commit()

    def catalog_counts(
        self,
        *,
        permitted_scopes: list[str],
        project_id: str | None = None,
        include_archived: bool = False,
    ) -> dict[str, int]:
        """Scope-first indexed aggregate counts for permitted structured records and ordinary notes."""
        counts = {
            "memories": 0,
            "tasks_open": 0,
            "tasks_done": 0,
            "projects": 0,
            "documents": 0,
            "sessions": 0,
            "notes": 0,
        }
        if not permitted_scopes:
            return counts

        where: list[str] = []
        params: list[Any] = []
        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="scope_id")
        if scope_sql:
            where.append(scope_sql)
            params.extend(scope_params)
        if not include_archived:
            where.append("archived = 0")
        if project_id:
            where.append("project_id = ?")
            params.append(project_id)

        sql_where = (" WHERE " + " AND ".join(where)) if where else ""
        with self._lock:
            rows = self._conn.execute(
                f"SELECT kind, status, COUNT(*) AS cnt FROM records{sql_where} GROUP BY kind, status",
                params,
            ).fetchall()
            for r in rows:
                k, st, c = r["kind"], r["status"], int(r["cnt"])
                if k == "memory":
                    counts["memories"] += c
                elif k == "task":
                    if st in ("done", "cancelled"):
                        counts["tasks_done"] += c
                    else:
                        counts["tasks_open"] += c
                elif k == "project":
                    counts["projects"] += c
                elif k == "document":
                    counts["documents"] += c
                elif k == "session":
                    counts["sessions"] += c

            n_where: list[str] = []
            n_params: list[Any] = []
            if scope_sql:
                n_where.append(scope_sql)
                n_params.extend(scope_params)
            if project_id:
                n_where.append("project_id = ?")
                n_params.append(project_id)
            n_sql_where = (" WHERE " + " AND ".join(n_where)) if n_where else ""
            counts["notes"] = int(
                self._conn.execute(f"SELECT COUNT(*) FROM vault_notes{n_sql_where}", n_params).fetchone()[0]
            )
        return counts

    def catalog_area_counts(
        self,
        *,
        permitted_scopes: list[str],
        project_id: str | None = None,
        include_archived: bool = False,
    ) -> tuple[dict[str, int], dict[str, int]]:
        """Return (record_counts_by_top_scope, note_counts_by_top_scope) strictly filtered in SQL."""
        rec_counts: dict[str, int] = {}
        note_counts: dict[str, int] = {}
        if not permitted_scopes:
            return rec_counts, note_counts

        where: list[str] = []
        params: list[Any] = []
        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="scope_id")
        if scope_sql:
            where.append(scope_sql)
            params.extend(scope_params)
        if not include_archived:
            where.append("archived = 0")
        if project_id:
            where.append("project_id = ?")
            params.append(project_id)
        sql_where = (" WHERE " + " AND ".join(where)) if where else ""

        n_where: list[str] = []
        n_params: list[Any] = []
        if scope_sql:
            n_where.append(scope_sql)
            n_params.extend(scope_params)
        if project_id:
            n_where.append("project_id = ?")
            n_params.append(project_id)
        n_sql_where = (" WHERE " + " AND ".join(n_where)) if n_where else ""

        with self._lock:
            for r in self._conn.execute(
                f"SELECT scope_id, COUNT(*) AS cnt FROM records{sql_where} GROUP BY scope_id",
                params,
            ).fetchall():
                top = str(r["scope_id"]).split("/", 1)[0].lower()
                rec_counts[top] = rec_counts.get(top, 0) + int(r["cnt"])
            for r in self._conn.execute(
                f"SELECT scope_id, COUNT(*) AS cnt FROM vault_notes{n_sql_where} GROUP BY scope_id",
                n_params,
            ).fetchall():
                top = str(r["scope_id"]).split("/", 1)[0].lower()
                note_counts[top] = note_counts.get(top, 0) + int(r["cnt"])
        return rec_counts, note_counts

    def query_catalog_records(
        self,
        *,
        permitted_scopes: list[str],
        project_id: str | None = None,
        kinds: list[str] | None = None,
        statuses: list[str] | None = None,
        include_archived: bool = False,
        query: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """
        Scope-first SQL query returning compact catalog columns ONLY (never reads body_text).
        When `query` is provided, uses FTS5 with scope predicate enforced in SQL before LIMIT.
        """
        if not permitted_scopes:
            return []

        where: list[str] = []
        params: list[Any] = []
        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="r.scope_id")
        if scope_sql:
            where.append(scope_sql)
            params.extend(scope_params)
        if project_id:
            where.append("r.project_id = ?")
            params.append(project_id)
        if kinds:
            placeholders = ",".join("?" for _ in kinds)
            where.append(f"r.kind IN ({placeholders})")
            params.extend(kinds)
        if statuses:
            placeholders = ",".join("?" for _ in statuses)
            where.append(f"r.status IN ({placeholders})")
            params.extend(statuses)
        if not include_archived:
            where.append("r.archived = 0")

        cols = (
            "r.id, r.kind, r.record_type, r.scope_id, r.project_id, r.title, r.status, "
            "r.origin, r.revision, r.archived, r.recorded_at, r.updated_at, "
            "r.short_description, r.folder, r.tags_json, r.metadata_json"
        )
        clean_q = (query or "").strip()
        with self._lock:
            if clean_q:
                tokens = [t.replace('"', "") for t in clean_q.split() if t.replace('"', "")]
                fts_expr = " AND ".join(f'"{t}"*' for t in tokens) if tokens else '""'
                sql_where = " AND ".join(["records_fts MATCH ?"] + where)
                try:
                    rows = self._conn.execute(
                        f"""
                        SELECT {cols}, bm25(records_fts) AS bm25_score
                        FROM records_fts
                        JOIN records r ON r.id = records_fts.id
                        WHERE {sql_where}
                        ORDER BY bm25(records_fts) ASC, r.updated_at DESC, r.id ASC
                        LIMIT ?
                        """,
                        [fts_expr, *params, limit],
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
            else:
                sql_where = (" WHERE " + " AND ".join(where)) if where else ""
                rows = self._conn.execute(
                    f"""
                    SELECT {cols}, NULL AS bm25_score
                    FROM records r
                    {sql_where}
                    ORDER BY r.updated_at DESC, r.id ASC
                    LIMIT ?
                    """,
                    [*params, limit],
                ).fetchall()

        out: list[dict[str, Any]] = []
        for row in rows:
            try:
                meta = json.loads(row["metadata_json"])
            except Exception:
                meta = {}
            try:
                tags = json.loads(row["tags_json"]) if row["tags_json"] else []
            except Exception:
                tags = []
            out.append(
                {
                    "id": row["id"],
                    "kind": row["kind"],
                    "record_type": row["record_type"],
                    "scope_id": row["scope_id"],
                    "project_id": row["project_id"],
                    "title": row["title"],
                    "status": row["status"],
                    "origin": row["origin"],
                    "revision": int(row["revision"]),
                    "archived": bool(row["archived"]),
                    "recorded_at": row["recorded_at"],
                    "updated_at": row["updated_at"],
                    "short_description": row["short_description"] or "",
                    "folder": row["folder"],
                    "tags": tags,
                    "metadata": meta,
                    "bm25_score": row["bm25_score"],
                }
            )
        return out

    def query_catalog_notes(
        self,
        *,
        permitted_scopes: list[str],
        project_id: str | None = None,
        query: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Scope-first SQL query for ordinary non-managed vault notes."""
        if not permitted_scopes:
            return []

        where: list[str] = []
        params: list[Any] = []
        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="n.scope_id")
        if scope_sql:
            where.append(scope_sql)
            params.extend(scope_params)
        if project_id:
            where.append("n.project_id = ?")
            params.append(project_id)

        clean_q = (query or "").strip()
        with self._lock:
            if clean_q:
                tokens = [t.replace('"', "") for t in clean_q.split() if t.replace('"', "")]
                fts_expr = " AND ".join(f'"{t}"*' for t in tokens) if tokens else '""'
                sql_where = " AND ".join(["vault_notes_fts MATCH ?"] + where)
                try:
                    rows = self._conn.execute(
                        f"""
                        SELECT n.*, bm25(vault_notes_fts) AS bm25_score
                        FROM vault_notes_fts
                        JOIN vault_notes n ON n.note_path = vault_notes_fts.note_path
                        WHERE {sql_where}
                        ORDER BY bm25(vault_notes_fts) ASC, n.updated_at DESC, n.note_path ASC
                        LIMIT ?
                        """,
                        [fts_expr, *params, limit],
                    ).fetchall()
                except sqlite3.OperationalError:
                    rows = []
            else:
                sql_where = (" WHERE " + " AND ".join(where)) if where else ""
                rows = self._conn.execute(
                    f"""
                    SELECT n.*, NULL AS bm25_score
                    FROM vault_notes n
                    {sql_where}
                    ORDER BY n.updated_at DESC, n.note_path ASC
                    LIMIT ?
                    """,
                    [*params, limit],
                ).fetchall()

        out: list[dict[str, Any]] = []
        for row in rows:
            try:
                tags = json.loads(row["tags_json"]) if row["tags_json"] else []
            except Exception:
                tags = []
            out.append(
                {
                    "id": f"note:{row['note_path']}",
                    "kind": "note",
                    "record_type": "note",
                    "scope_id": row["scope_id"],
                    "project_id": row["project_id"],
                    "title": row["title"],
                    "status": "current",
                    "revision": 1,
                    "archived": False,
                    "updated_at": row["updated_at"],
                    "short_description": row["short_description"] or "",
                    "folder": row["folder"],
                    "path": "/" + row["note_path"],
                    "tags": tags,
                    "metadata": {},
                    "bm25_score": row["bm25_score"],
                }
            )
        return out

    def get_permitted_relations_batch(
        self, record_ids: list[str], permitted_scopes: list[str]
    ) -> dict[str, list[dict[str, str]]]:
        """Batch fetch relations for record_ids, filtering target records by permitted_scopes in SQL."""
        if not record_ids or not permitted_scopes:
            return {}
        placeholders = ",".join("?" for _ in record_ids)
        scope_sql, scope_params = self._scope_sql_clause(permitted_scopes, col="t.scope_id")
        scope_clause = f" AND {scope_sql}" if scope_sql else ""
        sql = f"""
            SELECT rel.source_id, rel.rel_type, rel.target_id, t.title AS target_title
            FROM relations rel
            JOIN records t ON t.id = rel.target_id
            WHERE rel.source_id IN ({placeholders}) AND t.archived = 0{scope_clause}
            ORDER BY rel.source_id ASC, rel.rel_type ASC, rel.target_id ASC
        """
        result: dict[str, list[dict[str, str]]] = {}
        with self._lock:
            rows = self._conn.execute(sql, [*record_ids, *scope_params]).fetchall()
        for r in rows:
            bucket = result.setdefault(r["source_id"], [])
            if len(bucket) < 8:
                bucket.append({"type": r["rel_type"], "target_id": r["target_id"]})
        return result

    def explain_query_plan(self, sql: str, params: list[Any] | tuple[Any, ...] = ()) -> list[str]:
        """Return EXPLAIN QUERY PLAN detail lines for performance verification."""
        with self._lock:
            rows = self._conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()
        return [str(r["detail"]) for r in rows]

    # -- Catalog Cursors ------------------------------------------------------

    def save_cursor(
        self,
        *,
        cursor_id: str,
        version: int,
        context_id: str,
        client_id: str,
        scope_hash: str,
        project_id: str | None,
        filter_hash: str,
        payload: dict[str, Any],
        issued_at: str,
        expires_at: str,
    ) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM catalog_cursors WHERE expires_at <= ?", (utc_now_iso(),))
            self._conn.execute(
                """
                INSERT OR REPLACE INTO catalog_cursors(
                    cursor_id, version, context_id, client_id, scope_hash, project_id,
                    filter_hash, payload_json, issued_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cursor_id,
                    version,
                    context_id,
                    client_id,
                    scope_hash,
                    project_id,
                    filter_hash,
                    json.dumps(payload, ensure_ascii=False),
                    issued_at,
                    expires_at,
                ),
            )
            self._conn.commit()

    def get_cursor(self, cursor_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM catalog_cursors WHERE cursor_id = ?", (cursor_id,)
            ).fetchone()
            if not row:
                return None
            out = dict(row)
            out["payload"] = json.loads(out.pop("payload_json"))
            return out

    def rebuild_from_vault(self, vault_dir: Path) -> int:
        """Rebuild records, FTS5, relations, record_sources, and ordinary vault_notes solely from Markdown files."""
        with self._lock:
            self._conn.execute("DELETE FROM records")
            self._conn.execute("DELETE FROM records_fts")
            self._conn.execute("DELETE FROM relations")
            self._conn.execute("DELETE FROM record_sources")
            self._conn.execute("DELETE FROM vault_notes")
            self._conn.execute("DELETE FROM vault_notes_fts")
            self._conn.commit()

        area_folders = self._area_folders_map()
        count = 0
        note_warnings = 0
        for md_path in sorted(vault_dir.rglob("*.md")):
            if self._index_markdown_file(vault_dir, md_path):
                count += 1
            else:
                note = project_ordinary_note(vault_dir=vault_dir, md_path=md_path, area_folders=area_folders)
                if note is not None:
                    self.upsert_vault_note(note)
                else:
                    try:
                        rel = md_path.relative_to(vault_dir)
                        if rel.parts and rel.parts[0] in area_folders and md_path.name not in ("INDEX.md", "TASKS.md") and "Trash" not in rel.parts:
                            raw = md_path.read_text(encoding="utf-8")
                            parse_markdown(raw)
                    except Exception:
                        note_warnings += 1
        self.set_meta("catalog_schema_version", CATALOG_SCHEMA_VERSION)
        self.set_meta("excerpt_version", EXCERPT_VERSION)
        self.set_meta("catalog_note_warnings", str(note_warnings))
        self.set_meta("last_rebuild_at", utc_now_iso())
        return count

    def reconcile_vault(self, vault_dir: Path) -> dict[str, int]:
        """
        Incremental reconciliation of vault Markdown files (managed records + ordinary notes) into SQLite (R12).
        Discovers new notes, updates manually edited/renamed notes, and removes deleted notes.
        """
        seen_ids: set[str] = set()
        seen_notes: set[str] = set()
        updated = 0
        added = 0
        removed = 0
        note_warnings = 0
        area_folders = self._area_folders_map()

        existing_map: dict[str, tuple[str, str, int]] = {}
        existing_notes: dict[str, str] = {}
        with self._lock:
            for row in self._conn.execute("SELECT id, file_path, content_hash, revision FROM records").fetchall():
                existing_map[row["id"]] = (row["file_path"], row["content_hash"], int(row["revision"]))
            for row in self._conn.execute("SELECT note_path, content_hash FROM vault_notes").fetchall():
                existing_notes[row["note_path"]] = row["content_hash"]

        for md_path in sorted(vault_dir.rglob("*.md")):
            if md_path.is_symlink():
                continue
            rel = md_path.relative_to(vault_dir)
            if rel.parts and rel.parts[0] == "System":
                continue
            try:
                raw = md_path.read_text(encoding="utf-8")
                meta, body = parse_markdown(raw)
            except Exception:
                if rel.parts and rel.parts[0] in area_folders:
                    note_warnings += 1
                continue
            record_id = meta.get("id")
            if isinstance(record_id, str) and meta.get("scope_id"):
                # Never resurrect a forgotten/tombstoned record during reconciliation (F05)
                if self.is_tombstoned(record_id=record_id):
                    if record_id in existing_map:
                        self.delete_record(record_id)
                        removed += 1
                    continue
                kind = _infer_kind(record_id, str(meta.get("type", "")))
                if kind is None:
                    continue
                seen_ids.add(record_id)
                rhash = content_hash(raw)
                prev = existing_map.get(record_id)
                if prev is None:
                    self.upsert_record(
                        record_id=record_id, kind=kind, meta=meta, body=body, file_path=md_path, raw_hash=rhash
                    )
                    added += 1
                elif prev[0] != str(md_path) or prev[1] != rhash:
                    # If file content changed on disk (manual Obsidian edit), bump revision so stale callers conflict
                    if prev[1] != rhash and int(meta.get("revision", 1)) <= prev[2]:
                        meta = dict(meta)
                        meta["revision"] = prev[2] + 1
                    self.upsert_record(
                        record_id=record_id, kind=kind, meta=meta, body=body, file_path=md_path, raw_hash=rhash
                    )
                    updated += 1
                continue

            # Ordinary non-managed Markdown note projection
            rel_posix = rel.as_posix()
            rhash = content_hash(raw)
            prev_note_hash = existing_notes.get(rel_posix)
            if prev_note_hash == rhash:
                seen_notes.add(rel_posix)
                continue
            note = project_ordinary_note(vault_dir=vault_dir, md_path=md_path, area_folders=area_folders)
            if note is not None:
                seen_notes.add(note["note_path"])
                self.upsert_vault_note(note)
                if prev_note_hash is None:
                    added += 1
                else:
                    updated += 1

        for stale_id in set(existing_map.keys()) - seen_ids:
            stale_path = Path(existing_map[stale_id][0])
            if not stale_path.exists():
                self.delete_record(stale_id)
                removed += 1

        for stale_note in set(existing_notes.keys()) - seen_notes:
            self.delete_vault_note(stale_note)
            removed += 1

        self.set_meta("catalog_note_warnings", str(note_warnings))
        self.set_meta("last_reconcile_at", utc_now_iso())
        return {"added": added, "updated": updated, "removed": removed}

    def reconcile_record_file(self, record_id: str) -> dict[str, Any] | None:
        """Check if a single record's file changed on disk and refresh its index entry before read (R12, F05)."""
        if self.is_tombstoned(record_id=record_id):
            self.delete_record(record_id)
            return None
        rec = self.get_record(record_id)
        if rec is None:
            return None
        path = Path(rec["file_path"])
        if not path.is_file():
            return rec
        raw = path.read_text(encoding="utf-8")
        rhash = content_hash(raw)
        if rhash == rec["content_hash"]:
            return rec
        try:
            meta, body = parse_markdown(raw)
        except Exception:
            return rec
        if meta.get("id") != record_id:
            return rec
        # Bump revision when manual disk edit is reconciled so stale callers get revision_conflict
        if int(meta.get("revision", 1)) <= int(rec["revision"]):
            meta = dict(meta)
            meta["revision"] = int(rec["revision"]) + 1
        self.upsert_record(
            record_id=record_id,
            kind=rec["kind"],
            meta=meta,
            body=body,
            file_path=path,
            raw_hash=rhash,
        )
        return self.get_record(record_id)

    def _index_markdown_file(self, vault_dir: Path, md_path: Path) -> bool:
        rel = md_path.relative_to(vault_dir)
        if rel.parts and rel.parts[0] == "System":
            return False
        raw = md_path.read_text(encoding="utf-8")
        try:
            meta, body = parse_markdown(raw)
        except Exception:
            return False
        record_id = meta.get("id")
        if not isinstance(record_id, str) or not meta.get("scope_id"):
            return False
        if self.is_tombstoned(record_id=record_id):
            return False
        kind = _infer_kind(record_id, str(meta.get("type", "")))
        if kind is None:
            return False
        self.upsert_record(
            record_id=record_id,
            kind=kind,
            meta=meta,
            body=body,
            file_path=md_path,
            raw_hash=content_hash(raw),
        )
        return True

    # -- Events ---------------------------------------------------------------

    def find_event_by_source(self, client_id: str, source_event_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM events WHERE client_id = ? AND source_event_id = ?",
                (client_id, source_event_id),
            ).fetchone()
            return dict(row) if row else None

    def get_event(self, event_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()
            return dict(row) if row else None

    def insert_event(self, evt: dict[str, Any], *, client_id: str, c_hash: str, file_path: Path) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO events(
                    id, session_id, scope_id, client_id, source_event_id,
                    sequence, speaker, event_type, recorded_at, content_hash, file_path
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evt["id"],
                    evt["session_id"],
                    evt["scope_id"],
                    client_id,
                    evt.get("source_event_id"),
                    int(evt["sequence"]),
                    evt["speaker"],
                    evt["event_type"],
                    evt["recorded_at"],
                    c_hash,
                    str(file_path),
                ),
            )
            self.set_meta("last_capture_at", evt["recorded_at"])
            self._conn.commit()

    def list_session_events(self, session_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM events WHERE session_id = ? ORDER BY sequence ASC",
                (session_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def delete_event_index(self, event_id: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM events WHERE id = ?", (event_id,))
            self._conn.commit()

    # -- Idempotency ----------------------------------------------------------

    def get_idempotency(self, client_id: str, key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM idempotency_receipts WHERE client_id = ? AND idempotency_key = ?",
                (client_id, key),
            ).fetchone()
            return dict(row) if row else None

    def save_idempotency(
        self,
        *,
        client_id: str,
        key: str,
        operation: str,
        request_hash: str,
        response: dict[str, Any],
        scope_id: str | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO idempotency_receipts(
                    client_id, idempotency_key, operation, request_hash, scope_id, response_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    client_id,
                    key,
                    operation,
                    request_hash,
                    scope_id,
                    json.dumps(response, ensure_ascii=False),
                    utc_now_iso(),
                ),
            )
            self._conn.commit()

    # -- Contexts -------------------------------------------------------------

    def save_context(self, ctx: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO contexts(
                    context_id, client_id, allowed_scopes_json, purpose, project_id,
                    policy_version, created_at, expires_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ctx["context_id"],
                    ctx["client_id"],
                    json.dumps(ctx["allowed_scopes"]),
                    ctx["purpose"],
                    ctx.get("project_id"),
                    ctx["policy_version"],
                    ctx["created_at"],
                    ctx["expires_at"],
                ),
            )
            self._conn.commit()

    def get_context(self, context_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM contexts WHERE context_id = ?", (context_id,)).fetchone()
            if not row:
                return None
            out = dict(row)
            out["allowed_scopes"] = json.loads(out.pop("allowed_scopes_json"))
            return out

    # -- Tombstones -----------------------------------------------------------

    def add_tombstone(
        self, *, record_id: str, kind: str, scope_id: str, fingerprints: list[str], reason: str
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO tombstones(
                    record_id, kind, scope_id, fingerprints_json, forgotten_at, reason
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (record_id, kind, scope_id, json.dumps(fingerprints), utc_now_iso(), reason),
            )
            self._conn.commit()

    def is_tombstoned(self, *, record_id: str | None = None, fingerprint: str | None = None) -> bool:
        with self._lock:
            if record_id:
                row = self._conn.execute("SELECT 1 FROM tombstones WHERE record_id = ?", (record_id,)).fetchone()
                if row:
                    return True
            if fingerprint:
                rows = self._conn.execute("SELECT fingerprints_json FROM tombstones").fetchall()
                for row in rows:
                    if fingerprint in json.loads(row["fingerprints_json"]):
                        return True
            return False

    # -- Jobs -----------------------------------------------------------------

    def enqueue_job(self, *, job_id: str, job_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        now = utc_now_iso()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO jobs(job_id, job_type, status, payload_json, created_at, updated_at)
                VALUES (?, ?, 'pending', ?, ?, ?)
                """,
                (job_id, job_type, json.dumps(payload, ensure_ascii=False), now, now),
            )
            self._conn.commit()
        return {"job_id": job_id, "job_type": job_type, "status": "pending", "created_at": now}

    def list_jobs(self, *, status: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if status:
                rows = self._conn.execute("SELECT * FROM jobs WHERE status = ? ORDER BY created_at ASC", (status,)).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM jobs ORDER BY created_at ASC").fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["payload"] = json.loads(item.pop("payload_json"))
            out.append(item)
        return out

    def list_due_jobs(self, *, now_iso: str | None = None, limit: int = 25) -> list[dict[str, Any]]:
        """List pending and due retry_wait jobs bounded by limit (prevents busy retry loops)."""
        now = now_iso or utc_now_iso()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM jobs
                WHERE status = 'pending'
                   OR (status = 'retry_wait' AND (next_attempt_at IS NULL OR next_attempt_at <= ?))
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (now, limit),
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            item["payload"] = json.loads(item.pop("payload_json"))
            out.append(item)
        return out

    def update_job_status(
        self,
        job_id: str,
        status: str,
        *,
        last_error: str | None = None,
        inc_attempts: bool = False,
        lease_until: str | None = None,
        next_attempt_at: str | None = None,
    ) -> None:
        with self._lock:
            if inc_attempts:
                self._conn.execute(
                    "UPDATE jobs SET status=?, attempts=attempts+1, lease_until=?, last_error=?, next_attempt_at=?, updated_at=? WHERE job_id=?",
                    (status, lease_until, last_error, next_attempt_at, utc_now_iso(), job_id),
                )
            else:
                self._conn.execute(
                    "UPDATE jobs SET status=?, lease_until=?, last_error=?, next_attempt_at=?, updated_at=? WHERE job_id=?",
                    (status, lease_until, last_error, next_attempt_at, utc_now_iso(), job_id),
                )
            self._conn.commit()

    def recover_abandoned_jobs(self) -> int:
        """Reset any 'running' jobs whose lease expired (or after restart) back to 'retry_wait' or 'failed'."""
        now = utc_now_iso()
        with self._lock:
            rows = self._conn.execute(
                "SELECT job_id, attempts, max_attempts, lease_until FROM jobs WHERE status = 'running'"
            ).fetchall()
            recovered = 0
            for row in rows:
                if row["lease_until"] and row["lease_until"] > now:
                    continue
                next_status = "failed" if row["attempts"] >= row["max_attempts"] else "retry_wait"
                self._conn.execute(
                    "UPDATE jobs SET status=?, lease_until=NULL, last_error=?, updated_at=? WHERE job_id=?",
                    (next_status, "Recovered abandoned running job on startup", now, row["job_id"]),
                )
                recovered += 1
            self._conn.commit()
        return recovered

    def delete_jobs_for_target(self, target_id: str) -> int:
        """Remove pending/retry jobs referencing a forgotten record or document."""
        with self._lock:
            rows = self._conn.execute("SELECT job_id, payload_json FROM jobs").fetchall()
            removed = 0
            for row in rows:
                payload = json.loads(row["payload_json"])
                if target_id in payload.values():
                    self._conn.execute("DELETE FROM jobs WHERE job_id = ?", (row["job_id"],))
                    removed += 1
            self._conn.commit()
        return removed

    def stats(self) -> dict[str, Any]:
        with self._lock:
            record_count = self._conn.execute("SELECT COUNT(*) FROM records WHERE archived = 0").fetchone()[0]
            event_count = self._conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            pending_jobs = self._conn.execute("SELECT COUNT(*) FROM jobs WHERE status IN ('pending', 'retry_wait')").fetchone()[0]
            failed_jobs = self._conn.execute("SELECT COUNT(*) FROM jobs WHERE status = 'failed'").fetchone()[0]
        return {
            "active_records": record_count,
            "events": event_count,
            "pending_jobs": pending_jobs,
            "failed_jobs": failed_jobs,
            "last_capture_at": self.get_meta("last_capture_at"),
            "last_consolidation_at": self.get_meta("last_consolidation_at"),
            "index_updated_at": self.get_meta("index_updated_at"),
        }

    @staticmethod
    def _row_to_record(row: sqlite3.Row) -> dict[str, Any]:
        keys = row.keys()
        return {
            "id": row["id"],
            "kind": row["kind"],
            "record_type": row["record_type"],
            "scope_id": row["scope_id"],
            "project_id": row["project_id"],
            "title": row["title"],
            "status": row["status"],
            "origin": row["origin"],
            "revision": row["revision"],
            "file_path": row["file_path"],
            "content_hash": row["content_hash"],
            "archived": bool(row["archived"]),
            "recorded_at": row["recorded_at"],
            "updated_at": row["updated_at"],
            "short_description": row["short_description"] if "short_description" in keys else "",
            "folder": row["folder"] if "folder" in keys else None,
            "tags": json.loads(row["tags_json"]) if "tags_json" in keys and row["tags_json"] else [],
            "source_key": row["source_key"] if "source_key" in keys else None,
            "domain_id": row["domain_id"] if "domain_id" in keys else None,
            "content_version": int(row["content_version"]) if "content_version" in keys and row["content_version"] else 1,
            "write_version": int(row["write_version"]) if "write_version" in keys and row["write_version"] else 1,
            "metadata": json.loads(row["metadata_json"]),
            "body": row["body_text"],
        }

    # -- Privacy-Safe Operation Metrics & Retention (WP4) ---------------------

    def record_operation_metric(
        self,
        *,
        metric_id: str,
        recorded_at: str,
        operation: str,
        client_id: str,
        scope_ids: list[str],
        elapsed_ms: float,
        request_bytes: int,
        response_bytes: int,
        result_count: int | None = None,
        evidence_chars: int | None = None,
        truncated: bool = False,
        estimated_response_tokens: int = 0,
        provider: str | None = None,
        model: str | None = None,
        provider_input_tokens: int | None = None,
        provider_output_tokens: int | None = None,
        provider_total_tokens: int | None = None,
        provider_cache_tokens: int | None = None,
        provider_latency_ms: float | None = None,
        outcome: str = "ok",
    ) -> None:
        """Append one content-free operational metric row into SQLite."""
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO operation_metrics(
                    metric_id, recorded_at, operation, client_id, scope_ids_json,
                    elapsed_ms, request_bytes, response_bytes, result_count, evidence_chars,
                    truncated, estimated_response_tokens, provider, model,
                    provider_input_tokens, provider_output_tokens, provider_total_tokens,
                    provider_cache_tokens, provider_latency_ms, outcome
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    metric_id,
                    recorded_at,
                    operation,
                    client_id,
                    json.dumps(sorted(set(scope_ids)), ensure_ascii=False),
                    round(float(elapsed_ms), 3),
                    int(request_bytes),
                    int(response_bytes),
                    int(result_count) if result_count is not None else None,
                    int(evidence_chars) if evidence_chars is not None else None,
                    1 if truncated else 0,
                    int(estimated_response_tokens),
                    provider,
                    model,
                    int(provider_input_tokens) if provider_input_tokens is not None else None,
                    int(provider_output_tokens) if provider_output_tokens is not None else None,
                    int(provider_total_tokens) if provider_total_tokens is not None else None,
                    int(provider_cache_tokens) if provider_cache_tokens is not None else None,
                    round(float(provider_latency_ms), 3) if provider_latency_ms is not None else None,
                    outcome,
                ),
            )
            self._conn.commit()

    def compact_operation_metrics(self, *, cutoff_iso: str) -> dict[str, int]:
        """Aggregate raw metric rows older than `cutoff_iso` into daily rollups and delete expired raw rows."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM operation_metrics WHERE recorded_at < ?",
                (cutoff_iso,),
            ).fetchall()
            if not rows:
                return {"compacted_rows": 0, "daily_buckets_updated": 0}

            buckets: dict[tuple[str, str], dict[str, Any]] = {}
            for r in rows:
                day = str(r["recorded_at"])[:10]
                op = str(r["operation"])
                b = buckets.setdefault(
                    (day, op),
                    {
                        "call_count": 0,
                        "ok_count": 0,
                        "error_count": 0,
                        "provider_error_count": 0,
                        "total_elapsed_ms": 0.0,
                        "total_request_bytes": 0,
                        "total_response_bytes": 0,
                        "total_estimated_response_tokens": 0,
                        "truncated_count": 0,
                        "gemini_calls": 0,
                        "provider_input_tokens": 0,
                        "provider_output_tokens": 0,
                        "provider_total_tokens": 0,
                        "provider_cache_tokens": 0,
                    },
                )
                b["call_count"] += 1
                if r["outcome"] == "ok":
                    b["ok_count"] += 1
                else:
                    b["error_count"] += 1
                if r["outcome"] == "provider_error":
                    b["provider_error_count"] += 1
                b["total_elapsed_ms"] += float(r["elapsed_ms"] or 0.0)
                b["total_request_bytes"] += int(r["request_bytes"] or 0)
                b["total_response_bytes"] += int(r["response_bytes"] or 0)
                b["total_estimated_response_tokens"] += int(r["estimated_response_tokens"] or 0)
                b["truncated_count"] += int(r["truncated"] or 0)
                if r["provider"] == "gemini":
                    b["gemini_calls"] += 1
                b["provider_input_tokens"] += int(r["provider_input_tokens"] or 0)
                b["provider_output_tokens"] += int(r["provider_output_tokens"] or 0)
                b["provider_total_tokens"] += int(r["provider_total_tokens"] or 0)
                b["provider_cache_tokens"] += int(r["provider_cache_tokens"] or 0)

            for (day, op), b in buckets.items():
                self._conn.execute(
                    """
                    INSERT INTO operation_metrics_daily(
                        day, operation, call_count, ok_count, error_count, provider_error_count,
                        total_elapsed_ms, total_request_bytes, total_response_bytes,
                        total_estimated_response_tokens, truncated_count, gemini_calls,
                        provider_input_tokens, provider_output_tokens, provider_total_tokens, provider_cache_tokens
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(day, operation) DO UPDATE SET
                        call_count = call_count + excluded.call_count,
                        ok_count = ok_count + excluded.ok_count,
                        error_count = error_count + excluded.error_count,
                        provider_error_count = provider_error_count + excluded.provider_error_count,
                        total_elapsed_ms = total_elapsed_ms + excluded.total_elapsed_ms,
                        total_request_bytes = total_request_bytes + excluded.total_request_bytes,
                        total_response_bytes = total_response_bytes + excluded.total_response_bytes,
                        total_estimated_response_tokens = total_estimated_response_tokens + excluded.total_estimated_response_tokens,
                        truncated_count = truncated_count + excluded.truncated_count,
                        gemini_calls = gemini_calls + excluded.gemini_calls,
                        provider_input_tokens = provider_input_tokens + excluded.provider_input_tokens,
                        provider_output_tokens = provider_output_tokens + excluded.provider_output_tokens,
                        provider_total_tokens = provider_total_tokens + excluded.provider_total_tokens,
                        provider_cache_tokens = provider_cache_tokens + excluded.provider_cache_tokens
                    """,
                    (
                        day,
                        op,
                        b["call_count"],
                        b["ok_count"],
                        b["error_count"],
                        b["provider_error_count"],
                        b["total_elapsed_ms"],
                        b["total_request_bytes"],
                        b["total_response_bytes"],
                        b["total_estimated_response_tokens"],
                        b["truncated_count"],
                        b["gemini_calls"],
                        b["provider_input_tokens"],
                        b["provider_output_tokens"],
                        b["provider_total_tokens"],
                        b["provider_cache_tokens"],
                    ),
                )
            self._conn.execute("DELETE FROM operation_metrics WHERE recorded_at < ?", (cutoff_iso,))
            self._conn.commit()
            return {"compacted_rows": len(rows), "daily_buckets_updated": len(buckets)}

    def query_usage_metrics(
        self,
        *,
        date_from: str | None = None,
        date_to: str | None = None,
        operation: str | None = None,
        interval: str = "total",
    ) -> dict[str, Any]:
        """Return privacy-safe aggregate operational metrics (never per-query details or content)."""
        clauses: list[str] = []
        params: list[Any] = []
        if date_from:
            clauses.append("recorded_at >= ?")
            params.append(date_from)
        if date_to:
            # Inclusive end-of-day when YYYY-MM-DD is supplied
            end_val = f"{date_to}T23:59:59Z" if len(date_to) == 10 else date_to
            clauses.append("recorded_at <= ?")
            params.append(end_val)
        if operation:
            clauses.append("operation = ?")
            params.append(operation)

        where_sql = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        daily_clauses: list[str] = []
        daily_params: list[Any] = []
        if date_from:
            daily_clauses.append("day >= ?")
            daily_params.append(date_from[:10])
        if date_to:
            daily_clauses.append("day <= ?")
            daily_params.append(date_to[:10])
        if operation:
            daily_clauses.append("operation = ?")
            daily_params.append(operation)
        daily_where = (" WHERE " + " AND ".join(daily_clauses)) if daily_clauses else ""

        with self._lock:
            raw_rows = self._conn.execute(
                f"SELECT * FROM operation_metrics{where_sql} ORDER BY recorded_at ASC", params
            ).fetchall()
            daily_rows = self._conn.execute(
                f"SELECT * FROM operation_metrics_daily{daily_where} ORDER BY day ASC", daily_params
            ).fetchall()

        latencies = sorted(float(r["elapsed_ms"] or 0.0) for r in raw_rows)

        def _pct(vals: list[float], p: float) -> float:
            if not vals:
                return 0.0
            idx = min(len(vals) - 1, max(0, int(round((p / 100.0) * (len(vals) - 1)))))
            return round(vals[idx], 3)

        total_calls = 0
        ok_count = 0
        error_count = 0
        provider_error_count = 0
        total_elapsed = 0.0
        total_req_bytes = 0
        total_resp_bytes = 0
        total_est_tokens = 0
        truncated_count = 0
        gemini_calls = 0
        prov_in: int | None = None
        prov_out: int | None = None
        prov_tot: int | None = None
        prov_cache: int | None = None

        by_op: dict[str, dict[str, Any]] = {}
        by_day: dict[str, dict[str, Any]] = {}

        def _add_opt(cur: int | None, val: Any) -> int | None:
            if val is None:
                return cur
            return (cur or 0) + int(val)

        for r in raw_rows:
            op = str(r["operation"])
            day = str(r["recorded_at"])[:10]
            total_calls += 1
            is_ok = r["outcome"] == "ok"
            ok_count += 1 if is_ok else 0
            error_count += 0 if is_ok else 1
            if r["outcome"] == "provider_error":
                provider_error_count += 1
            total_elapsed += float(r["elapsed_ms"] or 0.0)
            total_req_bytes += int(r["request_bytes"] or 0)
            total_resp_bytes += int(r["response_bytes"] or 0)
            total_est_tokens += int(r["estimated_response_tokens"] or 0)
            truncated_count += int(r["truncated"] or 0)
            if r["provider"] == "gemini":
                gemini_calls += 1
            prov_in = _add_opt(prov_in, r["provider_input_tokens"])
            prov_out = _add_opt(prov_out, r["provider_output_tokens"])
            prov_tot = _add_opt(prov_tot, r["provider_total_tokens"])
            prov_cache = _add_opt(prov_cache, r["provider_cache_tokens"])

            ob = by_op.setdefault(op, {"call_count": 0, "error_count": 0, "total_response_bytes": 0, "truncated_count": 0})
            ob["call_count"] += 1
            ob["error_count"] += 0 if is_ok else 1
            ob["total_response_bytes"] += int(r["response_bytes"] or 0)
            ob["truncated_count"] += int(r["truncated"] or 0)

            db = by_day.setdefault(day, {"call_count": 0, "error_count": 0, "total_response_bytes": 0, "gemini_calls": 0})
            db["call_count"] += 1
            db["error_count"] += 0 if is_ok else 1
            db["total_response_bytes"] += int(r["response_bytes"] or 0)
            db["gemini_calls"] += 1 if r["provider"] == "gemini" else 0

        for d in daily_rows:
            op = str(d["operation"])
            day = str(d["day"])
            c = int(d["call_count"])
            total_calls += c
            ok_count += int(d["ok_count"])
            error_count += int(d["error_count"])
            provider_error_count += int(d["provider_error_count"])
            total_elapsed += float(d["total_elapsed_ms"])
            total_req_bytes += int(d["total_request_bytes"])
            total_resp_bytes += int(d["total_response_bytes"])
            total_est_tokens += int(d["total_estimated_response_tokens"])
            truncated_count += int(d["truncated_count"])
            gemini_calls += int(d["gemini_calls"])
            if d["gemini_calls"]:
                prov_in = _add_opt(prov_in, d["provider_input_tokens"])
                prov_out = _add_opt(prov_out, d["provider_output_tokens"])
                prov_tot = _add_opt(prov_tot, d["provider_total_tokens"])
                prov_cache = _add_opt(prov_cache, d["provider_cache_tokens"])

            ob = by_op.setdefault(op, {"call_count": 0, "error_count": 0, "total_response_bytes": 0, "truncated_count": 0})
            ob["call_count"] += c
            ob["error_count"] += int(d["error_count"])
            ob["total_response_bytes"] += int(d["total_response_bytes"])
            ob["truncated_count"] += int(d["truncated_count"])

            db = by_day.setdefault(day, {"call_count": 0, "error_count": 0, "total_response_bytes": 0, "gemini_calls": 0})
            db["call_count"] += c
            db["error_count"] += int(d["error_count"])
            db["total_response_bytes"] += int(d["total_response_bytes"])
            db["gemini_calls"] += int(d["gemini_calls"])

        avg_resp = round(total_resp_bytes / total_calls, 2) if total_calls else 0.0
        avg_req = round(total_req_bytes / total_calls, 2) if total_calls else 0.0
        avg_est_tok = round(total_est_tokens / total_calls, 2) if total_calls else 0.0
        trunc_rate = round(truncated_count / total_calls, 4) if total_calls else 0.0
        avg_lat = round(total_elapsed / total_calls, 3) if total_calls else 0.0

        result: dict[str, Any] = {
            "call_count": total_calls,
            "ok_count": ok_count,
            "error_count": error_count,
            "provider_error_count": provider_error_count,
            "latency_ms": {
                "p50": _pct(latencies, 50),
                "p95": _pct(latencies, 95),
                "avg": avg_lat,
            },
            "avg_request_bytes": avg_req,
            "avg_response_bytes": avg_resp,
            "total_response_bytes": total_resp_bytes,
            "estimated_response_tokens_approx": {
                "total": total_est_tokens,
                "avg": avg_est_tok,
                "method": "utf8_bytes_div_4_approx",
                "is_estimate": True,
            },
            "provider_usage": {
                "gemini_calls": gemini_calls,
                "input_tokens": prov_in,
                "output_tokens": prov_out,
                "total_tokens": prov_tot,
                "cache_tokens": prov_cache,
            },
            "truncation_rate": trunc_rate,
            "by_operation": {
                op: {
                    "call_count": vals["call_count"],
                    "error_count": vals["error_count"],
                    "avg_response_bytes": round(vals["total_response_bytes"] / vals["call_count"], 2)
                    if vals["call_count"]
                    else 0.0,
                    "truncation_rate": round(vals["truncated_count"] / vals["call_count"], 4)
                    if vals["call_count"]
                    else 0.0,
                }
                for op, vals in sorted(by_op.items())
            },
        }
        if interval == "day":
            result["by_day"] = [{"day": day, **vals} for day, vals in sorted(by_day.items())]
        return result


def scope_permitted(record_scope: str, allowed_scopes: list[str]) -> bool:
    """Hierarchical scope check: 'personal' grants 'personal' and 'personal/*'."""
    rec = record_scope.strip().lower()
    for allowed in allowed_scopes:
        a = allowed.strip().lower()
        if a == "*" or rec == a or rec.startswith(a + "/"):
            return True
    return False


def _infer_kind(record_id: str, rec_type: str) -> str | None:
    if record_id.startswith("mem_"):
        return "memory"
    if record_id.startswith("task_") or rec_type == "task":
        return "task"
    if record_id.startswith("prj_") or rec_type == "project":
        return "project"
    if record_id.startswith("ses_") or rec_type == "session":
        return "session"
    if record_id.startswith("doc_") or rec_type == "document":
        return "document"
    return None
