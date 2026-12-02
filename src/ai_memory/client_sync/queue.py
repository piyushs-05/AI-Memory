"""Durable local SQLite client queue (WAL + synchronous=FULL) with OS single-sender lock (Section 5)."""

from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from ..errors import MemoryServiceError
from ..ids import utc_now, utc_now_iso
from ..storage import atomic_write_json
from ..sync_models import SYNC_PROTOCOL_VERSION, canonical_item_digest, compute_metadata_sha256
from .config import DomainConfig
from .scan import StableSnapshot

if os.name != "nt":
    import fcntl
else:
    fcntl = None  # type: ignore[assignment]

DEFAULT_QUEUE_MAX_BYTES = 512 * 1024 * 1024  # 512 MiB

CLIENT_SCHEMA_SQL = """
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS domains (
    domain_id TEXT PRIMARY KEY,
    root TEXT NOT NULL UNIQUE,
    scope_id TEXT NOT NULL,
    project_id TEXT,
    policy_generation INTEGER NOT NULL CHECK(policy_generation >= 1),
    enabled INTEGER NOT NULL CHECK(enabled IN (0, 1)),
    last_scan_epoch INTEGER
);

CREATE TABLE IF NOT EXISTS files (
    domain_id TEXT NOT NULL REFERENCES domains(domain_id),
    source_key TEXT NOT NULL,
    file_identity TEXT,
    size_bytes INTEGER CHECK(size_bytes IS NULL OR size_bytes >= 0),
    mtime_ns INTEGER,
    observed_sha256 TEXT CHECK(observed_sha256 IS NULL OR length(observed_sha256) = 64),
    ack_sha256 TEXT CHECK(ack_sha256 IS NULL OR length(ack_sha256) = 64),
    ack_write_version INTEGER CHECK(ack_write_version IS NULL OR ack_write_version >= 1),
    ack_metadata_sha256 TEXT,
    remote_document_id TEXT,
    last_full_scan_epoch INTEGER,
    dirty INTEGER NOT NULL DEFAULT 1 CHECK(dirty IN (0, 1)),
    PRIMARY KEY(domain_id, source_key)
);

CREATE TABLE IF NOT EXISTS operations (
    operation_id TEXT PRIMARY KEY,
    domain_id TEXT NOT NULL REFERENCES domains(domain_id),
    source_key TEXT NOT NULL,
    request_json TEXT NOT NULL,
    request_sha256 TEXT NOT NULL CHECK(length(request_sha256) = 64),
    payload BLOB NOT NULL,
    state TEXT NOT NULL CHECK(state IN (
        'queued', 'sending', 'outcome_unknown', 'retry_wait',
        'acknowledged', 'conflict', 'rejected', 'blocked_auth', 'superseded'
    )),
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK(attempt_count >= 0),
    next_attempt_utc TEXT,
    error_code TEXT,
    receipt_json TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS operations_due ON operations(state, next_attempt_utc);
CREATE INDEX IF NOT EXISTS operations_identity ON operations(domain_id, source_key, state);
"""

_ACTIVE_STATES = ("queued", "sending", "outcome_unknown", "retry_wait")


class ClientQueue:
    """Durable local Sync v2 client queue with WAL + FULL durability and single-sender lock."""

    def __init__(self, state_root: Path, *, max_queue_bytes: int = DEFAULT_QUEUE_MAX_BYTES) -> None:
        self._state_root = state_root.resolve()
        self._state_root.mkdir(parents=True, exist_ok=True)
        self._db_path = self._state_root / "queue.sqlite3"
        self._lock_path = self._state_root / "sender.lock"
        self._max_queue_bytes = max_queue_bytes
        self._conn = sqlite3.connect(str(self._db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        # Assert WAL + FULL durability accepted (Section 5)
        mode_row = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
        if not mode_row or str(mode_row[0]).lower() != "wal":
            raise MemoryServiceError("processing_failed", f"Client queue requires WAL mode; got {mode_row}")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(CLIENT_SCHEMA_SQL)
        self._conn.execute(
            "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('schema_version', '2')"
        )
        self._conn.commit()

    def close(self) -> None:
        self._conn.close()

    @property
    def db_path(self) -> Path:
        return self._db_path

    @contextlib.contextmanager
    def sender_lock(self, *, blocking: bool = False) -> Iterator[bool]:
        """Single active sender lock per client state directory (T17)."""
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self._lock_path, "a+b")
        acquired = False
        try:
            if fcntl is not None:
                flags = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
                try:
                    fcntl.flock(fh.fileno(), flags)
                    acquired = True
                except BlockingIOError:
                    acquired = False
            else:
                import msvcrt

                mode = msvcrt.LK_LOCK if blocking else msvcrt.LK_NBLCK
                try:
                    fh.seek(0)
                    msvcrt.locking(fh.fileno(), mode, 1)
                    acquired = True
                except OSError:
                    acquired = False
            yield acquired
        finally:
            if acquired:
                try:
                    if fcntl is not None:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                    else:
                        import msvcrt

                        fh.seek(0)
                        msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            fh.close()

    def upsert_domain(self, domain: DomainConfig) -> None:
        self._conn.execute(
            """
            INSERT INTO domains(domain_id, root, scope_id, project_id, policy_generation, enabled)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(domain_id) DO UPDATE SET
                root=excluded.root,
                scope_id=excluded.scope_id,
                project_id=excluded.project_id,
                policy_generation=excluded.policy_generation,
                enabled=excluded.enabled
            """,
            (
                domain.domain_id,
                str(Path(domain.root).resolve()),
                domain.scope_id,
                domain.project_id,
                domain.policy_generation,
                1 if domain.enabled else 0,
            ),
        )
        self._conn.commit()

    def set_domain_enabled(self, domain_id: str, enabled: bool) -> None:
        self._conn.execute(
            "UPDATE domains SET enabled = ? WHERE domain_id = ?",
            (1 if enabled else 0, domain_id),
        )
        self._conn.commit()

    def list_known_files(self, domain_id: str) -> dict[str, dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM files WHERE domain_id = ?", (domain_id,)).fetchall()
        return {str(r["source_key"]): dict(r) for r in rows}

    def pending_payload_bytes(self) -> int:
        row = self._conn.execute(
            "SELECT COALESCE(SUM(LENGTH(payload)), 0) FROM operations WHERE state IN ('queued', 'sending', 'outcome_unknown', 'retry_wait', 'conflict')"
        ).fetchone()
        return int(row[0] or 0)

    def enqueue_snapshot(self, domain: DomainConfig, snapshot: StableSnapshot) -> dict[str, Any]:
        """
        Persist file observation and enqueue an immutable operation if changed.
        - If an operation is already inflight (attempt_count > 0), marks files.dirty=1 without altering inflight request (T12).
        - If an unsent queued operation (attempt_count == 0) exists, supersedes it with the newer snapshot.
        - Enforces backpressure cap (512 MiB default) by keeping dirty=1 without discarding accepted snapshots.
        """
        now = utc_now_iso()
        meta_sha = compute_metadata_sha256(
            title=snapshot.title, media_type=snapshot.media_type, project_id=domain.project_id
        )

        file_row = self._conn.execute(
            "SELECT * FROM files WHERE domain_id = ? AND source_key = ?",
            (domain.domain_id, snapshot.source_key),
        ).fetchone()

        ack_sha = file_row["ack_sha256"] if file_row else None
        ack_wv = file_row["ack_write_version"] if file_row else None
        ack_meta_sha = file_row["ack_metadata_sha256"] if file_row else None

        # Upsert file observation
        self._conn.execute(
            """
            INSERT INTO files(
                domain_id, source_key, file_identity, size_bytes, mtime_ns, observed_sha256,
                ack_sha256, ack_write_version, ack_metadata_sha256, remote_document_id, dirty
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
            ON CONFLICT(domain_id, source_key) DO UPDATE SET
                file_identity=excluded.file_identity,
                size_bytes=excluded.size_bytes,
                mtime_ns=excluded.mtime_ns,
                observed_sha256=excluded.observed_sha256,
                dirty=1
            """,
            (
                domain.domain_id,
                snapshot.source_key,
                snapshot.file_identity,
                snapshot.size_bytes,
                snapshot.mtime_ns,
                snapshot.sha256,
                ack_sha,
                ack_wv,
                ack_meta_sha,
                file_row["remote_document_id"] if file_row else None,
            ),
        )

        # Already matches acknowledged hash and metadata -> clean no-op
        if ack_sha == snapshot.sha256 and ack_meta_sha == meta_sha and ack_wv is not None:
            self._conn.execute(
                "UPDATE files SET dirty = 0 WHERE domain_id = ? AND source_key = ?",
                (domain.domain_id, snapshot.source_key),
            )
            self._conn.commit()
            return {"action": "unchanged", "source_key": snapshot.source_key}

        # Check active operation for this identity
        active = self._conn.execute(
            """
            SELECT operation_id, state, attempt_count, request_sha256
            FROM operations
            WHERE domain_id = ? AND source_key = ? AND state IN ('queued', 'sending', 'outcome_unknown', 'retry_wait')
            ORDER BY created_at DESC LIMIT 1
            """,
            (domain.domain_id, snapshot.source_key),
        ).fetchone()

        req_meta = {
            "version": SYNC_PROTOCOL_VERSION,
            "domain_id": domain.domain_id,
            "source_key": snapshot.source_key,
            "expected_write_version": ack_wv,
            "sha256": snapshot.sha256,
            "size_bytes": snapshot.size_bytes,
            "media_type": snapshot.media_type,
            "title": snapshot.title,
            "project_id": domain.project_id,
            "metadata_sha256": meta_sha,
        }
        req_digest = canonical_item_digest(
            version=SYNC_PROTOCOL_VERSION,
            domain_id=domain.domain_id,
            source_key=snapshot.source_key,
            expected_write_version=ack_wv,
            sha256=snapshot.sha256,
            size_bytes=snapshot.size_bytes,
            media_type=snapshot.media_type,
            title=snapshot.title,
            project_id=domain.project_id,
        )

        if active is not None:
            if active["request_sha256"] == req_digest:
                self._conn.commit()
                return {"action": "already_queued", "operation_id": active["operation_id"], "source_key": snapshot.source_key}
            if int(active["attempt_count"]) > 0 or active["state"] in ("sending", "outcome_unknown"):
                # Do NOT modify sent/inflight operation; keep dirty=1 so newer snapshot is queued after ack (T12)
                self._conn.commit()
                return {"action": "deferred_inflight", "operation_id": active["operation_id"], "source_key": snapshot.source_key}
            # Unsent (attempt_count == 0) -> supersede with newer snapshot
            self._conn.execute(
                "UPDATE operations SET state = 'superseded', payload = X'', updated_at = ? WHERE operation_id = ?",
                (now, active["operation_id"]),
            )

        # Backpressure check (Section 5)
        if self.pending_payload_bytes() + snapshot.size_bytes > self._max_queue_bytes:
            self._conn.commit()
            return {"action": "backpressure", "source_key": snapshot.source_key}

        op_id = str(uuid.uuid4())
        self._conn.execute(
            """
            INSERT INTO operations(
                operation_id, domain_id, source_key, request_json, request_sha256,
                payload, state, attempt_count, next_attempt_utc, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, 'queued', 0, ?, ?, ?)
            """,
            (
                op_id,
                domain.domain_id,
                snapshot.source_key,
                json.dumps(req_meta, ensure_ascii=False),
                req_digest,
                sqlite3.Binary(snapshot.raw_bytes),
                now,
                now,
                now,
            ),
        )
        self._conn.commit()
        return {"action": "queued", "operation_id": op_id, "source_key": snapshot.source_key}

    def recover_inflight_on_startup(self) -> int:
        """Convert any crashed 'sending' operations to 'outcome_unknown' for receipt lookup/replay (T12)."""
        now = utc_now_iso()
        cur = self._conn.execute(
            "UPDATE operations SET state = 'outcome_unknown', updated_at = ? WHERE state = 'sending'",
            (now,),
        )
        self._conn.commit()
        return cur.rowcount

    def list_outcome_unknown(self, domain_id: str, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            """
            SELECT * FROM operations
            WHERE domain_id = ? AND state = 'outcome_unknown'
            ORDER BY created_at ASC LIMIT ?
            """,
            (domain_id, limit),
        ).fetchall()
        return [self._row_to_op(r) for r in rows]

    def claim_due(self, domain_id: str, *, now_iso: str | None = None, limit: int = 32, max_bytes: int = 8 * 1024 * 1024) -> list[dict[str, Any]]:
        """Claim up to `limit` due operations respecting combined byte budget and incrementing attempt_count before send."""
        now = now_iso or utc_now_iso()
        rows = self._conn.execute(
            """
            SELECT o.* FROM operations o
            JOIN domains d ON d.domain_id = o.domain_id
            WHERE o.domain_id = ? AND d.enabled = 1
              AND (o.state = 'queued' OR (o.state = 'retry_wait' AND (o.next_attempt_utc IS NULL OR o.next_attempt_utc <= ?)))
            ORDER BY o.created_at ASC
            LIMIT ?
            """,
            (domain_id, now, limit * 2),
        ).fetchall()

        claimed: list[dict[str, Any]] = []
        total_bytes = 0
        for r in rows:
            if len(claimed) >= limit:
                break
            op = self._row_to_op(r)
            size = len(op["payload"])
            # Single-file mode allows one large file up to 25 MiB; multi-item batch respects 8 MiB
            if claimed and (total_bytes + size > max_bytes):
                continue
            self._conn.execute(
                "UPDATE operations SET state = 'sending', attempt_count = attempt_count + 1, updated_at = ? WHERE operation_id = ?",
                (now, op["operation_id"]),
            )
            op["state"] = "sending"
            op["attempt_count"] += 1
            claimed.append(op)
            total_bytes += size
            if size > max_bytes:
                break
        self._conn.commit()
        return claimed

    def mark_acknowledged(self, operation_id: str, receipt: dict[str, Any]) -> None:
        """Transactionally acknowledge operation and update files base (clears dirty only if observed_sha256 matches)."""
        now = utc_now_iso()
        row = self._conn.execute(
            "SELECT domain_id, source_key, request_json FROM operations WHERE operation_id = ?",
            (operation_id,),
        ).fetchone()
        if row is None:
            return
        req = json.loads(row["request_json"])
        ack_sha = str(receipt.get("sha256") or req["sha256"])
        ack_wv = int(receipt.get("write_version") or 1)
        doc_id = receipt.get("document_id")
        meta_sha = req.get("metadata_sha256")

        self._conn.execute(
            """
            UPDATE operations
            SET state = 'acknowledged', payload = X'', error_code = NULL, receipt_json = ?, updated_at = ?
            WHERE operation_id = ?
            """,
            (json.dumps(receipt, ensure_ascii=False), now, operation_id),
        )
        self._conn.execute(
            """
            UPDATE files
            SET ack_sha256 = ?,
                ack_write_version = ?,
                ack_metadata_sha256 = ?,
                remote_document_id = COALESCE(?, remote_document_id),
                dirty = CASE WHEN observed_sha256 = ? THEN 0 ELSE 1 END
            WHERE domain_id = ? AND source_key = ?
            """,
            (ack_sha, ack_wv, meta_sha, doc_id, ack_sha, row["domain_id"], row["source_key"]),
        )
        self._conn.commit()

    def mark_outcome_unknown(self, operation_ids: list[str], error_code: str = "transport_timeout") -> None:
        if not operation_ids:
            return
        now = utc_now_iso()
        for oid in operation_ids:
            self._conn.execute(
                "UPDATE operations SET state = 'outcome_unknown', error_code = ?, updated_at = ? WHERE operation_id = ?",
                (error_code, now, oid),
            )
        self._conn.commit()

    def mark_retry_wait(self, operation_id: str, *, delay_seconds: float, error_code: str) -> None:
        now = utc_now()
        due = (now + timedelta(seconds=max(1.0, delay_seconds))).strftime("%Y-%m-%dT%H:%M:%SZ")
        self._conn.execute(
            "UPDATE operations SET state = 'retry_wait', next_attempt_utc = ?, error_code = ?, updated_at = ? WHERE operation_id = ?",
            (due, error_code, now.strftime("%Y-%m-%dT%H:%M:%SZ"), operation_id),
        )
        self._conn.commit()

    def mark_terminal_error(self, operation_id: str, *, state: str, error_code: str, receipt: dict[str, Any] | None = None) -> None:
        if state not in ("conflict", "rejected", "blocked_auth"):
            raise ValueError(f"Unsupported terminal state: {state}")
        self._conn.execute(
            "UPDATE operations SET state = ?, error_code = ?, receipt_json = ?, updated_at = ? WHERE operation_id = ?",
            (state, error_code, json.dumps(receipt, ensure_ascii=False) if receipt else None, utc_now_iso(), operation_id),
        )
        self._conn.commit()

    def resolve_operation(self, operation_id: str, *, action: str = "drop") -> bool:
        """Manually resolve a conflict/rejected operation (CLI resolve)."""
        row = self._conn.execute("SELECT domain_id, source_key FROM operations WHERE operation_id = ?", (operation_id,)).fetchone()
        if row is None:
            return False
        now = utc_now_iso()
        if action == "retry":
            self._conn.execute(
                "UPDATE operations SET state = 'queued', next_attempt_utc = ?, error_code = NULL, updated_at = ? WHERE operation_id = ?",
                (now, now, operation_id),
            )
        else:
            self._conn.execute(
                "UPDATE operations SET state = 'superseded', payload = X'', updated_at = ? WHERE operation_id = ?",
                (now, operation_id),
            )
        self._conn.commit()
        return True

    def status_summary(self, domain_id: str | None = None) -> dict[str, Any]:
        """Compact <= 2 KiB status summary with counts and oldest pending age (Section 11)."""
        where = " WHERE domain_id = ?" if domain_id else ""
        params = (domain_id,) if domain_id else ()
        rows = self._conn.execute(
            f"SELECT state, COUNT(*) AS cnt FROM operations{where} GROUP BY state", params
        ).fetchall()
        counts = {str(r["state"]): int(r["cnt"]) for r in rows}

        oldest_row = self._conn.execute(
            f"SELECT MIN(created_at) FROM operations WHERE state IN ('queued', 'sending', 'outcome_unknown', 'retry_wait')"
            + (" AND domain_id = ?" if domain_id else ""),
            params,
        ).fetchone()
        oldest_age_s: float | None = None
        if oldest_row and oldest_row[0]:
            try:
                created = datetime.fromisoformat(str(oldest_row[0]).replace("Z", "+00:00"))
                oldest_age_s = round(max(0.0, (utc_now() - created).total_seconds()), 1)
            except Exception:
                pass

        last_ack = self._conn.execute(
            f"SELECT MAX(updated_at) FROM operations WHERE state = 'acknowledged'"
            + (" AND domain_id = ?" if domain_id else ""),
            params,
        ).fetchone()

        return {
            "queued": counts.get("queued", 0),
            "sending": counts.get("sending", 0),
            "outcome_unknown": counts.get("outcome_unknown", 0),
            "retry_wait": counts.get("retry_wait", 0),
            "acknowledged": counts.get("acknowledged", 0),
            "conflict": counts.get("conflict", 0),
            "rejected": counts.get("rejected", 0),
            "blocked_auth": counts.get("blocked_auth", 0),
            "pending_bytes": self.pending_payload_bytes(),
            "oldest_pending_age_s": oldest_age_s,
            "last_acknowledged_at": last_ack[0] if last_ack else None,
        }

    def export_manifest_json(self, domain: DomainConfig, dest_path: Path | None = None) -> Path:
        """Export human-readable manifest view from SQLite (never authoritative queue state)."""
        rows = self._conn.execute(
            "SELECT * FROM files WHERE domain_id = ? ORDER BY source_key ASC", (domain.domain_id,)
        ).fetchall()
        files_map: dict[str, Any] = {}
        for r in rows:
            files_map[str(r["source_key"])] = {
                "sha256": r["ack_sha256"],
                "write_version": r["ack_write_version"],
                "document_id": r["remote_document_id"],
                "dirty": bool(r["dirty"]),
            }
        target = dest_path or (self._state_root / f"manifest-{domain.domain_id}.json")
        atomic_write_json(
            target,
            {
                "schema_version": 2,
                "domain_id": domain.domain_id,
                "scope_id": domain.scope_id,
                "exported_at": utc_now_iso(),
                "files": files_map,
            },
        )
        return target

    @staticmethod
    def _row_to_op(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "operation_id": str(row["operation_id"]),
            "domain_id": str(row["domain_id"]),
            "source_key": str(row["source_key"]),
            "request": json.loads(row["request_json"]),
            "request_sha256": str(row["request_sha256"]),
            "payload": bytes(row["payload"]),
            "state": str(row["state"]),
            "attempt_count": int(row["attempt_count"]),
            "next_attempt_utc": row["next_attempt_utc"],
            "error_code": row["error_code"],
            "receipt": json.loads(row["receipt_json"]) if row["receipt_json"] else None,
            "created_at": str(row["created_at"]),
            "updated_at": str(row["updated_at"]),
        }
