"""Bounded single-worker background processor for consolidation, PDF/OCR extraction, and reconciliation (R12, R18-R20)."""

from __future__ import annotations

import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .access import ClientIdentity
from .documents import (
    EXTRACTOR_VERSION,
    MAX_EXCERPT_CHARS_IN_NOTE,
    extract_document_content,
    render_document_companion_body,
    versioned_extraction_cache_path,
)
from .frontmatter import content_hash, render_markdown
from .ids import utc_now, utc_now_iso
from .journal import FileMutationOp
from .storage import atomic_write_json

if TYPE_CHECKING:
    from .core import MemoryCore


class BackgroundWorker:
    """
    One bounded background worker processing queued jobs one at a time with leases,
    retries, restart recovery, and periodic vault reconciliation.
    """

    def __init__(
        self,
        core: "MemoryCore",
        *,
        poll_interval: float = 2.0,
        reconcile_interval: float = 15.0,
        lease_seconds: int = 120,
    ) -> None:
        self._core = core
        self._poll_interval = poll_interval
        self._reconcile_interval = reconcile_interval
        self._lease_seconds = lease_seconds
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_reconcile = 0.0

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._core.index.recover_abandoned_jobs()
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._loop, name="ai-memory-worker", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None

    def _loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = time.monotonic()
                if now - self._last_reconcile >= self._reconcile_interval:
                    self._core.index.recover_abandoned_jobs()
                    self._core.index.reconcile_vault(self._core.config.vault_dir)
                    self._last_reconcile = now
                self.run_once()
            except Exception as exc:
                try:
                    self._core.index.set_meta(
                        "last_worker_error",
                        f"{utc_now_iso()}:{type(exc).__name__}",
                    )
                except Exception:
                    pass
            self._stop_event.wait(self._poll_interval)

    def run_once(self) -> list[dict[str, Any]]:
        """Process currently due pending/retry_wait jobs one at a time."""
        outcomes: list[dict[str, Any]] = []
        now_iso = utc_now_iso()
        jobs = self._core.index.list_due_jobs(now_iso=now_iso, limit=25)
        for job in jobs:
            if job["attempts"] >= job["max_attempts"]:
                self._core.index.update_job_status(
                    job["job_id"], "failed", last_error=job.get("last_error") or "Max attempts reached"
                )
                continue
            jtype = job["job_type"]
            if jtype == "extract_document":
                outcomes.append(self._process_extract_document(job))
            elif jtype == "consolidate_session":
                outcomes.append(self._process_consolidate_session(job))
        return outcomes

    def _lease_until_iso(self) -> str:
        return (utc_now() + timedelta(seconds=self._lease_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _process_extract_document(self, job: dict[str, Any]) -> dict[str, Any]:
        job_id = job["job_id"]
        payload = job["payload"]
        doc_id = payload["document_id"]
        expected_cv = payload.get("content_version")
        expected_sha = payload.get("checksum_sha256")
        self._core.index.update_job_status(job_id, "running", inc_attempts=True, lease_until=self._lease_until_iso())

        rec = self._core.index.get_record(doc_id)
        if rec is None:
            self._core.index.update_job_status(job_id, "completed", last_error="Document no longer exists")
            return {"job_id": job_id, "status": "skipped"}

        snap_meta = dict(rec["metadata"])
        snap_cv = int(snap_meta.get("content_version") or rec.get("content_version") or 1)
        snap_sha = str(snap_meta.get("checksum_sha256") or "")

        # Pre-check fence before running potentially slow PDF/OCR extraction (I05, T08)
        if (expected_cv is not None and snap_cv != int(expected_cv)) or (expected_sha and snap_sha != expected_sha):
            self._core.index.update_job_status(job_id, "superseded", last_error="Superseded by newer content version")
            return {"job_id": job_id, "document_id": doc_id, "status": "superseded"}

        # Run extraction OUTSIDE global mutation lock
        result = extract_document_content(
            self._core.config,
            doc_id=doc_id,
            original_attachment_path=snap_meta["original_attachment_path"],
            media_type=snap_meta["media_type"],
        )

        # Publication fence: reacquire global mutation boundary and verify content_version + checksum match (I05, T08)
        try:
            with self._core.journal.mutation_boundary():
                current = self._core.index.get_record(doc_id)
                if current is None:
                    self._core.index.update_job_status(job_id, "superseded", last_error="Document removed before publish")
                    return {"job_id": job_id, "document_id": doc_id, "status": "superseded"}
                cur_meta = dict(current["metadata"])
                cur_cv = int(cur_meta.get("content_version") or current.get("content_version") or 1)
                cur_sha = str(cur_meta.get("checksum_sha256") or "")
                if cur_cv != snap_cv or cur_sha != snap_sha:
                    self._core.index.update_job_status(
                        job_id, "superseded", last_error="Stale extraction dropped at publication fence"
                    )
                    return {"job_id": job_id, "document_id": doc_id, "status": "superseded"}

                status = result["extraction_status"]
                result_with_ver = {
                    **result,
                    "content_version": cur_cv,
                    "checksum_sha256": cur_sha,
                    "extractor_version": EXTRACTOR_VERSION,
                }
                atomic_write_json(
                    versioned_extraction_cache_path(self._core.config, doc_id, cur_cv, cur_sha),
                    result_with_ver,
                )

                # Extraction advances revision ONLY; never advances content_version or write_version (I05)
                cur_meta["extraction_status"] = status
                cur_meta["extractor_version"] = EXTRACTOR_VERSION
                if result.get("page_count") is not None:
                    cur_meta["page_count"] = result["page_count"]
                cur_meta["revision"] = int(cur_meta["revision"]) + 1
                cur_meta["updated_at"] = utc_now_iso()

                new_body = render_document_companion_body(cur_meta, extraction_result=result)
                rendered = render_markdown(cur_meta, new_body)
                target_path = Path(current["file_path"])

                self._core.journal.save_revision_snapshot(
                    record_id=doc_id,
                    revision=current["revision"],
                    actor="system:worker",
                    reason="Document extraction update",
                    metadata=current["metadata"],
                    body=current["body"],
                    raw_markdown=target_path.read_text(encoding="utf-8") if target_path.exists() else "",
                )
                entry = self._core.journal.execute(
                    operation="extract_document",
                    ops=[
                        FileMutationOp(
                            path=target_path,
                            action="write",
                            after_content=rendered,
                            expected_before_hash=current["content_hash"],
                        )
                    ],
                    metadata={"document_id": doc_id, "job_id": job_id},
                )
                self._core.journal.mark_projecting(entry["mutation_id"])
                self._core.index.upsert_record(
                    record_id=doc_id,
                    kind="document",
                    meta=cur_meta,
                    body=new_body,
                    file_path=target_path,
                    raw_hash=content_hash(rendered),
                )
                self._core.journal.mark_completed(entry["mutation_id"])
                final_job_status = "failed" if status == "failed" else "completed"
                self._core.index.update_job_status(job_id, final_job_status, last_error=result.get("error"))
                return {"job_id": job_id, "document_id": doc_id, "extraction_status": status}
        except Exception as exc:
            next_attempt = (utc_now() + timedelta(seconds=min(300, 2 ** (job["attempts"] + 1)))).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            next_state = "failed" if job["attempts"] + 1 >= job["max_attempts"] else "retry_wait"
            self._core.index.update_job_status(
                job_id, next_state, last_error=str(exc), next_attempt_at=next_attempt if next_state == "retry_wait" else None
            )
            return {"job_id": job_id, "document_id": doc_id, "error": str(exc)}

    def _process_consolidate_session(self, job: dict[str, Any]) -> dict[str, Any]:
        scope_id = job["payload"]["scope_id"]
        worker_client = ClientIdentity(
            client_id="system_worker",
            label="background-worker",
            allowed_scopes=(scope_id,),
            can_write=True,
            can_forget=False,
        )
        ctx_resp = self._core.dispatch(
            client=worker_client,
            operation="open_context",
            payload={"purpose": f"background consolidation {job['job_id']}", "scopes": [scope_id]},
        )
        if not ctx_resp.get("ok"):
            self._core.index.update_job_status(job["job_id"], "failed", last_error="Could not open worker context")
            return {"job_id": job["job_id"], "error": "Could not open worker context"}
        ctx = self._core.index.get_context(ctx_resp["data"]["context_id"])
        assert ctx is not None
        return self._core._run_single_consolidation_job(job=job, client=worker_client, ctx=ctx)
