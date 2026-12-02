"""Durable non-rebuildable Sync v2 SQLite batch journal (WAL + synchronous=FULL, Section 9)."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import MemoryConfig
from .errors import MemoryServiceError
from .ids import new_id, utc_now_iso
from .storage import ensure_within

SYNC_JOURNAL_SCHEMA_VERSION = "2"

SYNC_JOURNAL_SCHEMA = """
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS schema_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK(state IN (
        'prepared', 'files_durable', 'committed_projection_pending', 'completed', 'repair_required'
    )),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS items (
    item_id TEXT PRIMARY KEY,
    operation_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    batch_id TEXT NOT NULL REFERENCES batches(batch_id),
    domain_id TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    request_sha256 TEXT NOT NULL CHECK(length(request_sha256) = 64),
    before_hash TEXT,
    after_hash TEXT,
    expected_write_version INTEGER,
    document_id TEXT,
    state TEXT NOT NULL CHECK(state IN (
        'prepared', 'files_durable', 'committed_projection_pending', 'completed',
        'conflict', 'rejected', 'repair_required'
    )),
    receipt_json TEXT,
    error_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(client_id, operation_id)
);

CREATE INDEX IF NOT EXISTS idx_sync_items_batch ON items(batch_id);
CREATE INDEX IF NOT EXISTS idx_sync_items_doc ON items(document_id);
CREATE INDEX IF NOT EXISTS idx_sync_items_state ON items(state);

CREATE TABLE IF NOT EXISTS targets (
    item_id TEXT NOT NULL REFERENCES items(item_id) ON DELETE CASCADE,
    relative_target TEXT NOT NULL,
    before_hash TEXT,
    after_hash TEXT NOT NULL,
    after_bytes BLOB NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('attachment', 'companion', 'cache', 'revision_snapshot')),
    PRIMARY KEY(item_id, relative_target)
);

CREATE TABLE IF NOT EXISTS reservations (
    scope_id TEXT NOT NULL,
    domain_id TEXT NOT NULL,
    source_key TEXT NOT NULL,
    item_id TEXT NOT NULL REFERENCES items(item_id) ON DELETE CASCADE,
    PRIMARY KEY(scope_id, domain_id, source_key)
);

CREATE TABLE IF NOT EXISTS outbox (
    job_id TEXT PRIMARY KEY,
    item_id TEXT REFERENCES items(item_id),
    document_id TEXT NOT NULL,
    content_version INTEGER NOT NULL CHECK(content_version >= 1),
    checksum TEXT NOT NULL CHECK(length(checksum) = 64),
    processor_version TEXT NOT NULL,
    job_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('inactive', 'active', 'dispatched', 'superseded', 'completed')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(document_id, content_version, checksum, processor_version, job_type)
);

CREATE TABLE IF NOT EXISTS receipt_tombstones (
    client_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    request_sha256 TEXT NOT NULL,
    outcome_marker TEXT NOT NULL,
    expired_at TEXT NOT NULL,
    PRIMARY KEY(client_id, operation_id)
);
"""


def _bytes_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class PreparedTarget:
    relative_target: str  # POSIX path relative to data_root
    before_hash: str | None
    after_hash: str
    after_bytes: bytes
    role: str  # attachment | companion | cache | revision_snapshot


@dataclass(frozen=True)
class PreparedItem:
    item_id: str
    operation_id: str
    client_id: str
    domain_id: str
    scope_id: str
    source_key: str
    request_sha256: str
    before_hash: str | None
    after_hash: str
    expected_write_version: int | None
    document_id: str
    targets: tuple[PreparedTarget, ...]
    planned_receipt: dict[str, Any]
    outbox_job: dict[str, Any] | None = None


@dataclass
class RecoveryReport:
    rolled_forward: list[str] = field(default_factory=list)
    projection_pending: list[str] = field(default_factory=list)
    repair_required: list[str] = field(default_factory=list)


class SyncJournal:
    """
    Durable non-rebuildable Sync v2 batch journal at records/sync-journal.sqlite3.
    Always acquired strictly inside MutationJournal.mutation_boundary() before MemoryIndex._lock.
    """

    def __init__(self, config: MemoryConfig) -> None:
        self._config = config
        self._lock = threading.RLock()
        self._config.records_dir.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(config.sync_journal_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            mode = self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
            if not mode or str(mode[0]).lower() != "wal":
                raise MemoryServiceError("processing_failed", f"SyncJournal requires WAL mode; got {mode}")
            self._conn.execute("PRAGMA synchronous=FULL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.executescript(SYNC_JOURNAL_SCHEMA)
            self._conn.execute(
                "INSERT OR REPLACE INTO schema_meta(key, value) VALUES ('schema_version', ?)",
                (SYNC_JOURNAL_SCHEMA_VERSION,),
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def lookup_receipt(self, client_id: str, operation_id: str) -> dict[str, Any] | None:
        """Look up an existing operation item or expired tombstone for (client_id, operation_id)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM items WHERE client_id = ? AND operation_id = ?",
                (client_id, operation_id),
            ).fetchone()
            if row is not None:
                return {
                    "found": True,
                    "expired": False,
                    "item_id": row["item_id"],
                    "domain_id": row["domain_id"],
                    "scope_id": row["scope_id"],
                    "source_key": row["source_key"],
                    "request_sha256": row["request_sha256"],
                    "state": row["state"],
                    "document_id": row["document_id"],
                    "receipt": json.loads(row["receipt_json"]) if row["receipt_json"] else None,
                    "error_code": row["error_code"],
                }
            tomb = self._conn.execute(
                "SELECT * FROM receipt_tombstones WHERE client_id = ? AND operation_id = ?",
                (client_id, operation_id),
            ).fetchone()
            if tomb is not None:
                return {
                    "found": True,
                    "expired": True,
                    "request_sha256": tomb["request_sha256"],
                    "outcome_marker": tomb["outcome_marker"],
                }
            return None

    def is_identity_fenced(self, scope_id: str, domain_id: str, source_key: str) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM reservations WHERE lower(scope_id) = lower(?) AND domain_id = ? AND source_key = ?",
                (scope_id, domain_id, source_key),
            ).fetchone()
            return row is not None

    def is_document_fenced(self, document_id: str) -> bool:
        """Check whether a document has an active unresolved/repair_required v2 mutation (T14)."""
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM items WHERE document_id = ? AND state IN ('prepared', 'files_durable', 'repair_required') LIMIT 1",
                (document_id,),
            ).fetchone()
            return row is not None

    def has_unresolved_items(self) -> bool:
        with self._lock:
            row = self._conn.execute(
                "SELECT 1 FROM items WHERE state IN ('prepared', 'files_durable', 'committed_projection_pending', 'repair_required') LIMIT 1"
            ).fetchone()
            return row is not None

    def prepare_batch(self, items: list[PreparedItem]) -> str:
        """
        Single synchronous=FULL transaction persisting batch, items, targets, identity reservations,
        and inactive outbox entries before touching any canonical target file (Section 9 step 3).
        """
        batch_id = new_id("sbat")
        now = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    "INSERT INTO batches(batch_id, state, created_at, updated_at) VALUES (?, 'prepared', ?, ?)",
                    (batch_id, now, now),
                )
                for item in items:
                    self._conn.execute(
                        """
                        INSERT INTO items(
                            item_id, operation_id, client_id, batch_id, domain_id, scope_id, source_key,
                            request_sha256, before_hash, after_hash, expected_write_version, document_id,
                            state, receipt_json, error_code, created_at, updated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'prepared', ?, NULL, ?, ?)
                        """,
                        (
                            item.item_id,
                            item.operation_id,
                            item.client_id,
                            batch_id,
                            item.domain_id,
                            item.scope_id,
                            item.source_key,
                            item.request_sha256,
                            item.before_hash,
                            item.after_hash,
                            item.expected_write_version,
                            item.document_id,
                            json.dumps(item.planned_receipt, ensure_ascii=False),
                            now,
                            now,
                        ),
                    )
                    self._conn.execute(
                        "INSERT INTO reservations(scope_id, domain_id, source_key, item_id) VALUES (?, ?, ?, ?)",
                        (item.scope_id, item.domain_id, item.source_key, item.item_id),
                    )
                    for t in item.targets:
                        self._conn.execute(
                            """
                            INSERT INTO targets(item_id, relative_target, before_hash, after_hash, after_bytes, role)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """,
                            (
                                item.item_id,
                                t.relative_target,
                                t.before_hash,
                                t.after_hash,
                                sqlite3.Binary(t.after_bytes),
                                t.role,
                            ),
                        )
                    if item.outbox_job:
                        ob = item.outbox_job
                        self._conn.execute(
                            """
                            INSERT OR IGNORE INTO outbox(
                                job_id, item_id, document_id, content_version, checksum,
                                processor_version, job_type, payload_json, state, created_at, updated_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'inactive', ?, ?)
                            """,
                            (
                                ob["job_id"],
                                item.item_id,
                                ob["document_id"],
                                int(ob["content_version"]),
                                ob["checksum"],
                                ob["processor_version"],
                                ob["job_type"],
                                json.dumps(ob["payload"], ensure_ascii=False),
                                now,
                                now,
                            ),
                        )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return batch_id

    def finalize_batch(
        self,
        *,
        batch_id: str,
        committed_items: dict[str, dict[str, Any]],
        conflict_items: dict[str, dict[str, Any]],
        repair_items: dict[str, str],
    ) -> list[dict[str, Any]]:
        """
        Single synchronous=FULL transaction finalizing committed receipts, activating outbox jobs,
        and marking any conflict/repair_required items (Section 9 step 6).
        Returns newly activated outbox entries.
        """
        now = utc_now_iso()
        activated_outbox: list[dict[str, Any]] = []
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                for item_id, receipt in committed_items.items():
                    self._conn.execute(
                        """
                        UPDATE items SET state = 'committed_projection_pending', receipt_json = ?, error_code = NULL, updated_at = ?
                        WHERE item_id = ?
                        """,
                        (json.dumps(receipt, ensure_ascii=False), now, item_id),
                    )
                    self._conn.execute(
                        "UPDATE outbox SET state = 'active', updated_at = ? WHERE item_id = ? AND state = 'inactive'",
                        (now, item_id),
                    )
                    rows = self._conn.execute(
                        "SELECT * FROM outbox WHERE item_id = ? AND state = 'active'", (item_id,)
                    ).fetchall()
                    for r in rows:
                        activated_outbox.append({**dict(r), "payload": json.loads(r["payload_json"])})

                for item_id, receipt in conflict_items.items():
                    self._conn.execute(
                        """
                        UPDATE items SET state = 'conflict', receipt_json = ?, error_code = 'revision_conflict', updated_at = ?
                        WHERE item_id = ?
                        """,
                        (json.dumps(receipt, ensure_ascii=False), now, item_id),
                    )
                    self._conn.execute("DELETE FROM reservations WHERE item_id = ?", (item_id,))
                    self._conn.execute("UPDATE targets SET after_bytes = X'' WHERE item_id = ?", (item_id,))

                for item_id, reason in repair_items.items():
                    # Retain reservation fence and payload bytes for repair_required (Section 9 step 5)
                    self._conn.execute(
                        "UPDATE items SET state = 'repair_required', error_code = ?, updated_at = ? WHERE item_id = ?",
                        (reason[:200], now, item_id),
                    )

                batch_state = "repair_required" if repair_items else (
                    "committed_projection_pending" if committed_items else "completed"
                )
                self._conn.execute(
                    "UPDATE batches SET state = ?, updated_at = ? WHERE batch_id = ?",
                    (batch_state, now, batch_id),
                )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return activated_outbox

    def mark_items_completed(self, batch_id: str, item_ids: list[str]) -> None:
        """Advance projected items to completed, release reservations, and compact target payload BLOBs."""
        now = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                for item_id in item_ids:
                    self._conn.execute(
                        "UPDATE items SET state = 'completed', updated_at = ? WHERE item_id = ? AND state = 'committed_projection_pending'",
                        (now, item_id),
                    )
                    self._conn.execute("DELETE FROM reservations WHERE item_id = ?", (item_id,))
                    # Compact payload bytes after durable canonical verification & receipt retention
                    self._conn.execute("UPDATE targets SET after_bytes = X'' WHERE item_id = ?", (item_id,))
                remaining = self._conn.execute(
                    "SELECT COUNT(*) FROM items WHERE batch_id = ? AND state NOT IN ('completed', 'conflict', 'rejected')",
                    (batch_id,),
                ).fetchone()[0]
                if int(remaining) == 0:
                    self._conn.execute(
                        "UPDATE batches SET state = 'completed', updated_at = ? WHERE batch_id = ?",
                        (now, batch_id),
                    )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

    def mark_outbox_dispatched(self, job_id: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE outbox SET state = 'dispatched', updated_at = ? WHERE job_id = ?",
                (utc_now_iso(), job_id),
            )
            self._conn.commit()

    def purge_for_forget(self, document_id: str) -> int:
        """
        Remove payload-bearing target BLOBs and receipt details for a forgotten document,
        retaining only content-free anti-replay tombstones (Section 10 & T18).
        """
        now = utc_now_iso()
        with self._lock:
            rows = self._conn.execute(
                "SELECT item_id, client_id, operation_id, request_sha256, state FROM items WHERE document_id = ?",
                (document_id,),
            ).fetchall()
            for r in rows:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO receipt_tombstones(client_id, operation_id, request_sha256, outcome_marker, expired_at)
                    VALUES (?, ?, ?, 'forgotten', ?)
                    """,
                    (r["client_id"], r["operation_id"], r["request_sha256"], now),
                )
                self._conn.execute("DELETE FROM reservations WHERE item_id = ?", (r["item_id"],))
                self._conn.execute("DELETE FROM targets WHERE item_id = ?", (r["item_id"],))
                self._conn.execute("DELETE FROM outbox WHERE item_id = ?", (r["item_id"],))
                self._conn.execute("DELETE FROM items WHERE item_id = ?", (r["item_id"],))
            self._conn.commit()
            return len(rows)

    def list_incomplete_items(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM items
                WHERE state IN ('prepared', 'files_durable', 'committed_projection_pending', 'repair_required')
                ORDER BY created_at ASC
                """
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                item = dict(r)
                trows = self._conn.execute("SELECT * FROM targets WHERE item_id = ?", (r["item_id"],)).fetchall()
                item["targets"] = [dict(t) for t in trows]
                out.append(item)
            return out

    def status_counts(self, domain_id: str | None = None) -> dict[str, int]:
        where = " WHERE domain_id = ?" if domain_id else ""
        params = (domain_id,) if domain_id else ()
        with self._lock:
            rows = self._conn.execute(
                f"SELECT state, COUNT(*) AS cnt FROM items{where} GROUP BY state", params
            ).fetchall()
            out = {str(r["state"]): int(r["cnt"]) for r in rows}
            out["fenced_identities"] = int(
                self._conn.execute(
                    "SELECT COUNT(*) FROM reservations" + (" WHERE domain_id = ?" if domain_id else ""),
                    params,
                ).fetchone()[0]
            )
            return out

    def recover(self, data_root: Path) -> RecoveryReport:
        """
        Startup crash recovery implementing Section 9 Crash Recovery Table (T06, T14):
        - prepared / files_durable: check every target's current disk hash.
          If all match before_hash or after_hash -> roll forward atomically and finalize receipt.
          If any matches a third hash (external edit) -> mark repair_required, keep fence!
        - committed_projection_pending: report for projection refresh.
        - repair_required: keep fenced and report.
        """
        from .sync_projection import publish_targets_batched

        report = RecoveryReport()
        incomplete = self.list_incomplete_items()
        for item in incomplete:
            state = item["state"]
            item_id = item["item_id"]
            if state == "repair_required":
                report.repair_required.append(item_id)
                continue
            if state == "committed_projection_pending":
                report.projection_pending.append(item_id)
                continue

            # prepared or files_durable: inspect every target on disk
            targets = item["targets"]
            safe = True
            for t in targets:
                p = ensure_within(data_root, data_root / t["relative_target"])
                cur_hash = _bytes_sha256(p.read_bytes()) if p.is_file() else None
                if cur_hash not in (t["before_hash"], t["after_hash"]):
                    safe = False
                    break

            if not safe:
                self.finalize_batch(
                    batch_id=item["batch_id"],
                    committed_items={},
                    conflict_items={},
                    repair_items={item_id: "third_hash_detected_on_recovery"},
                )
                report.repair_required.append(item_id)
                continue

            # Roll forward matching targets
            pub_targets = [
                PreparedTarget(
                    relative_target=t["relative_target"],
                    before_hash=t["before_hash"],
                    after_hash=t["after_hash"],
                    after_bytes=bytes(t["after_bytes"]),
                    role=t["role"],
                )
                for t in targets
            ]
            publish_targets_batched(data_root, {item_id: pub_targets}, allow_after_hash=True)
            receipt = json.loads(item["receipt_json"]) if item["receipt_json"] else {"status": "committed"}
            self.finalize_batch(
                batch_id=item["batch_id"],
                committed_items={item_id: receipt},
                conflict_items={},
                repair_items={},
            )
            report.rolled_forward.append(item_id)
            report.projection_pending.append(item_id)
        return report
