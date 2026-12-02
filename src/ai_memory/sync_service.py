"""Sync v2 server service: hello, plan, apply, receipts, and status (Sections 7, 9, 10)."""

from __future__ import annotations

import base64
import hashlib
import json
import threading
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .access import ClientIdentity
from .documents import (
    EXTRACTOR_VERSION,
    extract_inline_text_bytes,
    is_inline_text_eligible,
    render_document_companion_body,
    versioned_extraction_cache_path,
)
from .errors import MemoryServiceError
from .frontmatter import content_hash, render_markdown
from .ids import new_id, sha256_bytes, utc_now_iso
from .storage import ensure_within
from .sync_journal import PreparedItem, PreparedTarget, SyncJournal
from .sync_models import (
    SYNC_PROTOCOL_VERSION,
    ApplyRequest,
    PlanRequest,
    ReceiptsRequest,
    compute_metadata_sha256,
)
from .sync_policy import DomainRegistration, SyncDomainRegistry
from .sync_projection import publish_targets_batched

if TYPE_CHECKING:
    from .core import MemoryCore


def _bytes_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class SyncService:
    """
    Deterministic Sync v2 server handler.
    All canonical writes acquire MutationJournal.mutation_boundary() -> SyncJournal -> MemoryIndex.
    """

    def __init__(self, core: "MemoryCore") -> None:
        self._core = core
        self.domains = SyncDomainRegistry(core.config)
        self.journal = SyncJournal(core.config)
        self._server_epoch = new_id("epc")
        # Admission control: 1 active apply batch + at most 2 queued (Section 7)
        self._apply_lock = threading.Lock()
        self._apply_waiting = 0
        self._apply_waiting_lock = threading.Lock()

    def close(self) -> None:
        self.journal.close()

    def _require_enabled(self) -> None:
        if not self._core.config.sync_v2_enabled:
            raise MemoryServiceError(
                "not_found_or_unavailable",
                "Sync v2 is disabled on this server (set AI_MEMORY_SYNC_V2_ENABLED=1 to enable)",
            )

    def hello(self, *, client: ClientIdentity, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        self._require_enabled()
        inp = payload or {}
        device_id = inp.get("device_id")
        domain_id = inp.get("domain_id")
        policy_gen: int | None = None
        if isinstance(device_id, str) and isinstance(domain_id, str):
            reg = self.domains.authorize(
                client=client, device_id=device_id, domain_id=domain_id, operation="sync_v2_hello"
            )
            policy_gen = reg.policy_generation

        cfg = self._core.config
        return {
            "protocol_version": SYNC_PROTOCOL_VERSION,
            "server_epoch": self._server_epoch,
            "policy_version": cfg.policy_version,
            "policy_generation": policy_gen,
            "capabilities": {
                "batch_apply": bool(cfg.sync_v2_batch_enabled),
                "inline_small_text": True,
                "pull_changes": False,
            },
            "limits": {
                "max_plan_items": 100,
                "max_batch_items": cfg.sync_v2_max_batch_items if cfg.sync_v2_batch_enabled else 1,
                "max_batch_bytes": cfg.sync_v2_max_batch_bytes,
                "max_attachment_bytes": cfg.max_attachment_bytes,
                "max_request_bytes": cfg.sync_v2_max_request_bytes,
                "inline_text_max_bytes": cfg.sync_v2_inline_text_max_bytes,
            },
        }

    def plan(self, *, client: ClientIdentity, payload: dict[str, Any]) -> dict[str, Any]:
        self._require_enabled()
        req = PlanRequest.from_dict(payload)
        reg = self.domains.authorize(
            client=client, device_id=req.device_id, domain_id=req.domain_id, operation="sync_v2_plan"
        )

        results: list[dict[str, Any]] = []
        for item in req.items:
            if item.size_bytes > reg.max_file_bytes:
                results.append(
                    {"source_key": item.source_key, "decision": "invalid", "error_code": "too_large"}
                )
                continue
            if item.project_id != reg.project_id:
                results.append(
                    {"source_key": item.source_key, "decision": "invalid", "error_code": "validation_failed"}
                )
                continue
            if self.journal.is_identity_fenced(reg.scope_id, reg.domain_id, item.source_key):
                results.append(
                    {"source_key": item.source_key, "decision": "conflict", "error_code": "repair_required"}
                )
                continue

            existing = self._core.index.find_document_by_domain_source_key(
                reg.scope_id, reg.domain_id, item.source_key, include_archived=True
            )
            if existing is None:
                if item.expected_write_version is None:
                    results.append(
                        {
                            "source_key": item.source_key,
                            "decision": "upload_required",
                            "document_id": None,
                            "write_version": None,
                            "sha256": None,
                        }
                    )
                else:
                    results.append(
                        {
                            "source_key": item.source_key,
                            "decision": "conflict",
                            "error_code": "revision_conflict",
                            "document_id": None,
                            "write_version": None,
                            "sha256": None,
                        }
                    )
                continue

            meta = existing["metadata"]
            if existing.get("archived"):
                results.append(
                    {
                        "source_key": item.source_key,
                        "decision": "conflict",
                        "error_code": "revision_conflict",
                        "document_id": existing["id"],
                        "write_version": int(meta.get("write_version") or existing.get("write_version") or 1),
                        "sha256": meta.get("checksum_sha256"),
                    }
                )
                continue

            cur_wv = int(meta.get("write_version") or existing.get("write_version") or 1)
            cur_sha = str(meta.get("checksum_sha256") or "")
            cur_meta_sha = compute_metadata_sha256(
                title=str(meta.get("title") or ""),
                media_type=str(meta.get("media_type") or ""),
                project_id=meta.get("project_id"),
            )

            # Section 7 plan table: hash + user metadata equal -> unchanged + current receipt
            if cur_sha == item.sha256 and cur_meta_sha == item.metadata_sha256:
                results.append(
                    {
                        "source_key": item.source_key,
                        "decision": "unchanged",
                        "document_id": existing["id"],
                        "write_version": cur_wv,
                        "content_version": int(meta.get("content_version") or existing.get("content_version") or 1),
                        "revision": int(existing["revision"]),
                        "sha256": cur_sha,
                        "extraction_status": meta.get("extraction_status", "pending"),
                    }
                )
            elif item.expected_write_version == cur_wv:
                results.append(
                    {
                        "source_key": item.source_key,
                        "decision": "upload_required",
                        "document_id": existing["id"],
                        "write_version": cur_wv,
                        "sha256": cur_sha,
                    }
                )
            else:
                results.append(
                    {
                        "source_key": item.source_key,
                        "decision": "conflict",
                        "error_code": "revision_conflict",
                        "document_id": existing["id"],
                        "write_version": cur_wv,
                        "sha256": cur_sha,
                    }
                )

        return {
            "version": SYNC_PROTOCOL_VERSION,
            "domain_id": reg.domain_id,
            "policy_generation": reg.policy_generation,
            "results": results,
        }

    def apply(
        self,
        *,
        client: ClientIdentity,
        payload: dict[str, Any],
        fail_after_stage: str | None = None,
    ) -> dict[str, Any]:
        """
        Durable per-item batch apply (Section 7 & Section 9 steps 1-7).
        `fail_after_stage` supports test fault injection ('prepared' | 'mid_replace' | 'files_durable').
        """
        self._require_enabled()
        cfg = self._core.config
        max_items = cfg.sync_v2_max_batch_items if cfg.sync_v2_batch_enabled else 1
        req = ApplyRequest.from_dict(payload, max_items=max_items)
        reg = self.domains.authorize(
            client=client, device_id=req.device_id, domain_id=req.domain_id, operation="sync_v2_apply"
        )

        # Admission control: 1 active + at most 2 waiting, else 429 rate_limited (Section 7)
        with self._apply_waiting_lock:
            if self._apply_waiting >= 2 and self._apply_lock.locked():
                raise MemoryServiceError(
                    "rate_limited",
                    "Sync apply capacity exceeded; retry shortly",
                    retryable=True,
                    details={"retry_after_ms": 2000},
                )
            self._apply_waiting += 1
        try:
            with self._apply_lock:
                return self._apply_admitted(client=client, reg=reg, req=req, fail_after_stage=fail_after_stage)
        finally:
            with self._apply_waiting_lock:
                self._apply_waiting -= 1

    def _apply_admitted(
        self,
        *,
        client: ClientIdentity,
        reg: DomainRegistration,
        req: ApplyRequest,
        fail_after_stage: str | None,
    ) -> dict[str, Any]:
        cfg = self._core.config
        # Step 1: Decode, hash-check, and run inline small-text extraction OUTSIDE global lock
        decoded_items: dict[str, bytes] = {}
        pre_rejected: dict[str, dict[str, Any]] = {}
        total_decoded_bytes = 0

        for item in req.items:
            if item.project_id != reg.project_id:
                pre_rejected[item.operation_id] = {
                    "operation_id": item.operation_id,
                    "status": "rejected",
                    "error_code": "validation_failed",
                }
                continue
            if item.size_bytes > reg.max_file_bytes or item.size_bytes > cfg.max_attachment_bytes:
                pre_rejected[item.operation_id] = {
                    "operation_id": item.operation_id,
                    "status": "rejected",
                    "error_code": "too_large",
                }
                continue
            try:
                raw_bytes = base64.b64decode(item.content_base64, validate=True)
            except Exception:
                pre_rejected[item.operation_id] = {
                    "operation_id": item.operation_id,
                    "status": "rejected",
                    "error_code": "validation_failed",
                }
                continue
            if len(raw_bytes) != item.size_bytes or sha256_bytes(raw_bytes) != item.sha256:
                pre_rejected[item.operation_id] = {
                    "operation_id": item.operation_id,
                    "status": "rejected",
                    "error_code": "document_hash_mismatch",
                }
                continue
            if len(req.items) > 1 and (total_decoded_bytes + len(raw_bytes) > cfg.sync_v2_max_batch_bytes):
                pre_rejected[item.operation_id] = {
                    "operation_id": item.operation_id,
                    "status": "rejected",
                    "error_code": "too_large",
                }
                continue
            total_decoded_bytes += len(raw_bytes)
            decoded_items[item.operation_id] = raw_bytes

        # Step 2: Acquire global mutation boundary -> reauthorize -> resolve receipts -> prepare items
        final_outcomes: dict[str, dict[str, Any]] = dict(pre_rejected)
        prepared_items: list[PreparedItem] = []
        projection_records: dict[str, tuple[str, dict[str, Any], str, Path, str]] = {}

        with self._core.journal.mutation_boundary():
            # Re-verify current authorization under lock
            reg = self.domains.authorize(
                client=client, device_id=req.device_id, domain_id=req.domain_id, operation="sync_v2_apply"
            )

            for item in req.items:
                if item.operation_id in final_outcomes:
                    continue

                # Idempotent receipt lookup first (I04, T03)
                prior = self.journal.lookup_receipt(client.client_id, item.operation_id)
                if prior is not None:
                    if prior["request_sha256"] != item.request_digest:
                        final_outcomes[item.operation_id] = {
                            "operation_id": item.operation_id,
                            "status": "rejected",
                            "error_code": "idempotency_conflict",
                        }
                        continue
                    if prior.get("expired"):
                        final_outcomes[item.operation_id] = {
                            "operation_id": item.operation_id,
                            "status": "rejected",
                            "error_code": "receipt_expired",
                        }
                        continue
                    if prior["state"] == "repair_required":
                        final_outcomes[item.operation_id] = {
                            "operation_id": item.operation_id,
                            "status": "repair_required",
                            "document_id": prior["document_id"],
                            "error_code": "repair_required",
                        }
                        continue
                    if prior["receipt"]:
                        final_outcomes[item.operation_id] = prior["receipt"]
                        continue

                # Check identity fence (repair_required or in-progress)
                if self.journal.is_identity_fenced(reg.scope_id, reg.domain_id, item.source_key):
                    final_outcomes[item.operation_id] = {
                        "operation_id": item.operation_id,
                        "status": "repair_required",
                        "error_code": "repair_required",
                    }
                    continue

                raw_bytes = decoded_items[item.operation_id]
                existing = self._core.index.find_document_by_domain_source_key(
                    reg.scope_id, reg.domain_id, item.source_key, include_archived=True
                )
                # Reconcile existing companion disk hash if present
                if existing is not None:
                    existing = self._core.index.reconcile_record_file(existing["id"]) or existing

                # Evaluate exact decision table (Section 7)
                if existing is None:
                    if item.expected_write_version is not None:
                        final_outcomes[item.operation_id] = {
                            "operation_id": item.operation_id,
                            "status": "conflict",
                            "error_code": "revision_conflict",
                        }
                        continue
                    # Create new v2 document
                    prep, proj_tuple = self._build_create_item(
                        client=client, reg=reg, item=item, raw_bytes=raw_bytes
                    )
                    prepared_items.append(prep)
                    projection_records[prep.item_id] = proj_tuple
                    continue

                # Existing document found
                cur_meta = dict(existing["metadata"])
                cur_wv = int(cur_meta.get("write_version") or existing.get("write_version") or 1)
                cur_cv = int(cur_meta.get("content_version") or existing.get("content_version") or 1)
                cur_rev = int(existing["revision"])
                cur_sha = str(cur_meta.get("checksum_sha256") or "")
                cur_meta_sha = compute_metadata_sha256(
                    title=str(cur_meta.get("title") or ""),
                    media_type=str(cur_meta.get("media_type") or ""),
                    project_id=cur_meta.get("project_id"),
                )
                desired_meta_sha = compute_metadata_sha256(
                    title=item.title, media_type=item.media_type, project_id=item.project_id
                )

                # Archive flag cannot be silently cleared by normal sync (Section 10)
                if existing.get("archived"):
                    final_outcomes[item.operation_id] = {
                        "operation_id": item.operation_id,
                        "status": "conflict",
                        "document_id": existing["id"],
                        "write_version": cur_wv,
                        "sha256": cur_sha,
                        "error_code": "revision_conflict",
                    }
                    continue

                # Stale CAS check (apply ALWAYS enforces expected_write_version == cur_wv!)
                if item.expected_write_version != cur_wv:
                    final_outcomes[item.operation_id] = {
                        "operation_id": item.operation_id,
                        "status": "conflict",
                        "document_id": existing["id"],
                        "write_version": cur_wv,
                        "content_version": cur_cv,
                        "revision": cur_rev,
                        "sha256": cur_sha,
                        "error_code": "revision_conflict",
                    }
                    continue

                # Same bytes AND same user metadata -> unchanged (no mutation!)
                if cur_sha == item.sha256 and cur_meta_sha == desired_meta_sha:
                    final_outcomes[item.operation_id] = {
                        "operation_id": item.operation_id,
                        "status": "unchanged",
                        "document_id": existing["id"],
                        "sha256": cur_sha,
                        "content_version": cur_cv,
                        "write_version": cur_wv,
                        "revision": cur_rev,
                        "extraction_status": cur_meta.get("extraction_status", "pending"),
                        "indexed": True,
                    }
                    continue

                # Update existing v2 document (bytes changed and/or metadata changed)
                prep, proj_tuple = self._build_update_item(
                    client=client,
                    reg=reg,
                    item=item,
                    existing=existing,
                    raw_bytes=raw_bytes,
                    bytes_changed=(cur_sha != item.sha256),
                )
                prepared_items.append(prep)
                projection_records[prep.item_id] = proj_tuple

            batch_id = new_id("sbat")
            if prepared_items:
                # Step 3: Single synchronous=FULL prepare transaction
                batch_id = self.journal.prepare_batch(prepared_items)
                if fail_after_stage == "prepared":
                    raise RuntimeError(f"Simulated crash after prepared for batch {batch_id}")

                # Step 4-5: Batched atomic file publication with grouped directory fsyncs
                item_targets_map = {p.item_id: list(p.targets) for p in prepared_items}
                succeeded_ids, conflict_ids, repair_map = publish_targets_batched(
                    self._core.config.data_root,
                    item_targets_map,
                    fail_after_first_replace=(fail_after_stage == "mid_replace"),
                )
                if fail_after_stage == "files_durable":
                    raise RuntimeError(f"Simulated crash after files_durable for batch {batch_id}")

                prep_by_id = {p.item_id: p for p in prepared_items}
                committed_receipts: dict[str, dict[str, Any]] = {}
                conflict_receipts: dict[str, dict[str, Any]] = {}

                for iid in succeeded_ids:
                    p = prep_by_id[iid]
                    committed_receipts[iid] = p.planned_receipt
                for iid in conflict_ids:
                    p = prep_by_id[iid]
                    conflict_receipts[iid] = {
                        "operation_id": p.operation_id,
                        "status": "conflict",
                        "document_id": p.document_id,
                        "error_code": "revision_conflict",
                    }

                # Step 6: Single synchronous=FULL finalize transaction + outbox activation
                activated_outbox = self.journal.finalize_batch(
                    batch_id=batch_id,
                    committed_items=committed_receipts,
                    conflict_items=conflict_receipts,
                    repair_items=repair_map,
                )

                # Step 7: Project committed items into rebuildable SQLite index & enqueue outbox jobs
                projected_ok: list[str] = []
                for iid in succeeded_ids:
                    p = prep_by_id[iid]
                    rec_id, meta, body, comp_path, raw_hash = projection_records[iid]
                    try:
                        self._core.index.upsert_record(
                            record_id=rec_id,
                            kind="document",
                            meta=meta,
                            body=body,
                            file_path=comp_path,
                            raw_hash=raw_hash,
                        )
                        projected_ok.append(iid)
                        final_outcomes[p.operation_id] = {**committed_receipts[iid], "indexed": True}
                    except Exception:
                        final_outcomes[p.operation_id] = {**committed_receipts[iid], "indexed": False}

                for ob in activated_outbox:
                    self._core.index.enqueue_job(
                        job_id=ob["job_id"],
                        job_type=ob["job_type"],
                        payload=ob["payload"],
                    )
                    self.journal.mark_outbox_dispatched(ob["job_id"])

                if projected_ok:
                    self.journal.mark_items_completed(batch_id, projected_ok)

                for iid in conflict_ids:
                    p = prep_by_id[iid]
                    final_outcomes[p.operation_id] = conflict_receipts[iid]
                for iid, err in repair_map.items():
                    p = prep_by_id[iid]
                    final_outcomes[p.operation_id] = {
                        "operation_id": p.operation_id,
                        "status": "repair_required",
                        "document_id": p.document_id,
                        "error_code": "repair_required",
                    }

        ordered = [final_outcomes[item.operation_id] for item in req.items]
        return {
            "version": SYNC_PROTOCOL_VERSION,
            "batch_id": batch_id,
            "domain_id": reg.domain_id,
            "results": ordered,
        }

    def _build_create_item(
        self,
        *,
        client: ClientIdentity,
        reg: DomainRegistration,
        item: Any,
        raw_bytes: bytes,
    ) -> tuple[PreparedItem, tuple[str, dict[str, Any], str, Path, str]]:
        cfg = self._core.config
        doc_id = new_id("doc")
        now = utc_now_iso()
        original_filename = Path(item.source_key).name
        safe_ext = "".join(ch for ch in Path(original_filename).suffix if ch.isalnum() or ch == ".")[:12]
        # Versioned immutable attachment path (Section 9)
        att_rel = Path("attachments") / reg.scope_id.replace("/", "_") / f"{doc_id}--v1{safe_ext}"
        att_abs = ensure_within(cfg.records_dir, cfg.records_dir / att_rel)

        inline_ok = is_inline_text_eligible(
            raw_bytes, item.media_type, original_filename, max_bytes=cfg.sync_v2_inline_text_max_bytes
        )
        extraction_result: dict[str, Any] | None = None
        targets: list[PreparedTarget] = [
            PreparedTarget(
                relative_target=att_abs.relative_to(cfg.data_root.resolve()).as_posix(),
                before_hash=None,
                after_hash=_bytes_sha256(raw_bytes),
                after_bytes=raw_bytes,
                role="attachment",
            )
        ]
        outbox_job: dict[str, Any] | None = None

        if inline_ok:
            extraction_result = extract_inline_text_bytes(
                doc_id=doc_id, raw_bytes=raw_bytes, checksum_sha256=item.sha256, content_version=1
            )
            ext_status = extraction_result["extraction_status"]
            page_count = extraction_result.get("page_count")
            cache_abs = versioned_extraction_cache_path(cfg, doc_id, 1, item.sha256)
            cache_bytes = (json.dumps(extraction_result, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
            targets.append(
                PreparedTarget(
                    relative_target=cache_abs.relative_to(cfg.data_root.resolve()).as_posix(),
                    before_hash=None,
                    after_hash=_bytes_sha256(cache_bytes),
                    after_bytes=cache_bytes,
                    role="cache",
                )
            )
        else:
            ext_status = "pending"
            page_count = None
            outbox_job = {
                "job_id": new_id("job"),
                "document_id": doc_id,
                "content_version": 1,
                "checksum": item.sha256,
                "processor_version": EXTRACTOR_VERSION,
                "job_type": "extract_document",
                "payload": {
                    "document_id": doc_id,
                    "scope_id": reg.scope_id,
                    "media_type": item.media_type,
                    "content_version": 1,
                    "checksum_sha256": item.sha256,
                },
            }

        meta: dict[str, Any] = {
            "schema_version": "1.0",
            "id": doc_id,
            "type": "document",
            "scope_id": reg.scope_id,
            "project_id": item.project_id,
            "title": item.title,
            "revision": 1,
            "content_version": 1,
            "write_version": 1,
            "domain_id": reg.domain_id,
            "extractor_version": EXTRACTOR_VERSION if inline_ok else None,
            "original_attachment_path": att_rel.as_posix(),
            "original_filename": original_filename,
            "media_type": item.media_type,
            "checksum_sha256": item.sha256,
            "size_bytes": item.size_bytes,
            "acquisition_source": "sync_v2",
            "source_key": item.source_key,
            "acquired_at": now,
            "updated_at": now,
            "extraction_status": ext_status,
            "page_count": page_count,
            "derived_note_ids": [],
            "archived": False,
        }
        self._core.schemas.validate("document", meta)

        body = render_document_companion_body(meta, extraction_result=extraction_result)
        rendered = render_markdown(meta, body)
        rendered_bytes = rendered.encode("utf-8")
        comp_path = self._core._resolve_record_path(
            kind="document", scope_id=reg.scope_id, record_id=doc_id, title=item.title, folder=None
        )
        targets.append(
            PreparedTarget(
                relative_target=comp_path.relative_to(cfg.data_root.resolve()).as_posix(),
                before_hash=None,
                after_hash=_bytes_sha256(rendered_bytes),
                after_bytes=rendered_bytes,
                role="companion",
            )
        )

        receipt = {
            "operation_id": item.operation_id,
            "status": "committed",
            "document_id": doc_id,
            "sha256": item.sha256,
            "content_version": 1,
            "write_version": 1,
            "revision": 1,
            "extraction_status": ext_status,
        }
        prep = PreparedItem(
            item_id=str(uuid.uuid4()),
            operation_id=item.operation_id,
            client_id=client.client_id,
            domain_id=reg.domain_id,
            scope_id=reg.scope_id,
            source_key=item.source_key,
            request_sha256=item.request_digest,
            before_hash=None,
            after_hash=_bytes_sha256(rendered_bytes),
            expected_write_version=None,
            document_id=doc_id,
            targets=tuple(targets),
            planned_receipt=receipt,
            outbox_job=outbox_job,
        )
        return prep, (doc_id, meta, body, comp_path, content_hash(rendered))

    def _build_update_item(
        self,
        *,
        client: ClientIdentity,
        reg: DomainRegistration,
        item: Any,
        existing: dict[str, Any],
        raw_bytes: bytes,
        bytes_changed: bool,
    ) -> tuple[PreparedItem, tuple[str, dict[str, Any], str, Path, str]]:
        cfg = self._core.config
        doc_id = existing["id"]
        cur_meta = dict(existing["metadata"])
        cur_rev = int(existing["revision"])
        cur_cv = int(cur_meta.get("content_version") or existing.get("content_version") or 1)
        cur_wv = int(cur_meta.get("write_version") or existing.get("write_version") or 1)

        new_rev = cur_rev + 1
        new_wv = cur_wv + 1
        new_cv = cur_cv + 1 if bytes_changed else cur_cv
        now = utc_now_iso()
        original_filename = Path(item.source_key).name
        comp_path = Path(existing["file_path"])
        before_comp_bytes = comp_path.read_bytes() if comp_path.is_file() else None
        before_comp_hash = _bytes_sha256(before_comp_bytes) if before_comp_bytes is not None else None

        targets: list[PreparedTarget] = []

        # Include historical revision snapshot as an immutable journal target (Section 9)
        rev_snap_abs = ensure_within(
            cfg.records_dir, cfg.records_dir / "revisions" / doc_id / f"rev_{cur_rev:04d}.json"
        )
        if not rev_snap_abs.exists():
            rev_snap_bytes = (
                json.dumps(
                    {
                        "record_id": doc_id,
                        "revision": cur_rev,
                        "saved_at": now,
                        "superseded_by_actor": client.client_id,
                        "reason": f"sync_v2 update ({item.source_key})",
                        "metadata": cur_meta,
                        "body": existing["body"],
                        "raw_markdown": before_comp_bytes.decode("utf-8", errors="replace") if before_comp_bytes else "",
                    },
                    indent=2,
                    ensure_ascii=False,
                )
                + "\n"
            ).encode("utf-8")
            targets.append(
                PreparedTarget(
                    relative_target=rev_snap_abs.relative_to(cfg.data_root.resolve()).as_posix(),
                    before_hash=None,
                    after_hash=_bytes_sha256(rev_snap_bytes),
                    after_bytes=rev_snap_bytes,
                    role="revision_snapshot",
                )
            )

        outbox_job: dict[str, Any] | None = None
        extraction_result: dict[str, Any] | None = None
        att_rel_str = str(cur_meta["original_attachment_path"])

        if bytes_changed:
            # Write new versioned immutable attachment path; prior attachment stays intact!
            safe_ext = "".join(ch for ch in Path(original_filename).suffix if ch.isalnum() or ch == ".")[:12]
            att_rel = Path("attachments") / reg.scope_id.replace("/", "_") / f"{doc_id}--v{new_cv}{safe_ext}"
            att_abs = ensure_within(cfg.records_dir, cfg.records_dir / att_rel)
            att_rel_str = att_rel.as_posix()
            targets.append(
                PreparedTarget(
                    relative_target=att_abs.relative_to(cfg.data_root.resolve()).as_posix(),
                    before_hash=_bytes_sha256(att_abs.read_bytes()) if att_abs.is_file() else None,
                    after_hash=_bytes_sha256(raw_bytes),
                    after_bytes=raw_bytes,
                    role="attachment",
                )
            )
            inline_ok = is_inline_text_eligible(
                raw_bytes, item.media_type, original_filename, max_bytes=cfg.sync_v2_inline_text_max_bytes
            )
            if inline_ok:
                extraction_result = extract_inline_text_bytes(
                    doc_id=doc_id, raw_bytes=raw_bytes, checksum_sha256=item.sha256, content_version=new_cv
                )
                ext_status = extraction_result["extraction_status"]
                page_count = extraction_result.get("page_count")
                cache_abs = versioned_extraction_cache_path(cfg, doc_id, new_cv, item.sha256)
                cache_bytes = (json.dumps(extraction_result, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
                targets.append(
                    PreparedTarget(
                        relative_target=cache_abs.relative_to(cfg.data_root.resolve()).as_posix(),
                        before_hash=_bytes_sha256(cache_abs.read_bytes()) if cache_abs.is_file() else None,
                        after_hash=_bytes_sha256(cache_bytes),
                        after_bytes=cache_bytes,
                        role="cache",
                    )
                )
            else:
                ext_status = "pending"
                page_count = None
                outbox_job = {
                    "job_id": new_id("job"),
                    "document_id": doc_id,
                    "content_version": new_cv,
                    "checksum": item.sha256,
                    "processor_version": EXTRACTOR_VERSION,
                    "job_type": "extract_document",
                    "payload": {
                        "document_id": doc_id,
                        "scope_id": reg.scope_id,
                        "media_type": item.media_type,
                        "content_version": new_cv,
                        "checksum_sha256": item.sha256,
                    },
                }
        else:
            # Metadata-only update: do NOT re-extract or bump content_version (T13)
            ext_status = str(cur_meta.get("extraction_status") or "extracted")
            page_count = cur_meta.get("page_count")

        meta = dict(cur_meta)
        meta["title"] = item.title
        meta["original_filename"] = original_filename
        meta["media_type"] = item.media_type
        meta["project_id"] = item.project_id
        meta["checksum_sha256"] = item.sha256
        meta["size_bytes"] = item.size_bytes
        meta["original_attachment_path"] = att_rel_str
        meta["revision"] = new_rev
        meta["content_version"] = new_cv
        meta["write_version"] = new_wv
        meta["domain_id"] = reg.domain_id
        meta["updated_at"] = now
        meta["extraction_status"] = ext_status
        meta["page_count"] = page_count
        if bytes_changed and extraction_result is not None:
            meta["extractor_version"] = EXTRACTOR_VERSION
        self._core.schemas.validate("document", meta)

        body = (
            render_document_companion_body(meta, extraction_result=extraction_result)
            if bytes_changed
            else existing["body"]
        )
        rendered = render_markdown(meta, body)
        rendered_bytes = rendered.encode("utf-8")
        targets.append(
            PreparedTarget(
                relative_target=comp_path.relative_to(cfg.data_root.resolve()).as_posix(),
                before_hash=before_comp_hash,
                after_hash=_bytes_sha256(rendered_bytes),
                after_bytes=rendered_bytes,
                role="companion",
            )
        )

        receipt = {
            "operation_id": item.operation_id,
            "status": "committed",
            "document_id": doc_id,
            "sha256": item.sha256,
            "content_version": new_cv,
            "write_version": new_wv,
            "revision": new_rev,
            "extraction_status": ext_status,
        }
        prep = PreparedItem(
            item_id=str(uuid.uuid4()),
            operation_id=item.operation_id,
            client_id=client.client_id,
            domain_id=reg.domain_id,
            scope_id=reg.scope_id,
            source_key=item.source_key,
            request_sha256=item.request_digest,
            before_hash=before_comp_hash,
            after_hash=_bytes_sha256(rendered_bytes),
            expected_write_version=item.expected_write_version,
            document_id=doc_id,
            targets=tuple(targets),
            planned_receipt=receipt,
            outbox_job=outbox_job,
        )
        return prep, (doc_id, meta, body, comp_path, content_hash(rendered))

    def receipts(self, *, client: ClientIdentity, payload: dict[str, Any]) -> dict[str, Any]:
        self._require_enabled()
        req = ReceiptsRequest.from_dict(payload)
        reg = self.domains.authorize(
            client=client, device_id=req.device_id, domain_id=req.domain_id, operation="sync_v2_receipts"
        )
        out: list[dict[str, Any]] = []
        for oid in req.operation_ids:
            prior = self.journal.lookup_receipt(client.client_id, oid)
            if prior is None:
                out.append({"operation_id": oid, "found": False})
            elif prior.get("expired"):
                out.append({"operation_id": oid, "found": True, "expired": True, "error_code": "receipt_expired"})
            elif prior.get("domain_id") != reg.domain_id:
                out.append({"operation_id": oid, "found": False})
            else:
                out.append(
                    {
                        "operation_id": oid,
                        "found": True,
                        "state": prior["state"],
                        "receipt": prior["receipt"],
                        "error_code": prior["error_code"],
                    }
                )
        return {"version": SYNC_PROTOCOL_VERSION, "domain_id": reg.domain_id, "results": out}

    def status(self, *, client: ClientIdentity, payload: dict[str, Any]) -> dict[str, Any]:
        self._require_enabled()
        device_id = str(payload.get("device_id") or "")
        domain_id = str(payload.get("domain_id") or "")
        reg = self.domains.authorize(
            client=client, device_id=device_id, domain_id=domain_id, operation="sync_v2_status"
        )
        counts = self.journal.status_counts(domain_id=reg.domain_id)
        return {
            "version": SYNC_PROTOCOL_VERSION,
            "domain_id": reg.domain_id,
            "policy_generation": reg.policy_generation,
            "server_epoch": self._server_epoch,
            "counts": counts,
            "last_index_update_at": self._core.index.get_meta("index_updated_at"),
        }
