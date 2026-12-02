"""Unified Application Core implementing all logical operations (Design Section 9)."""

from __future__ import annotations

import base64
import json
import math
import re
import shutil
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from .access import AccessPolicy, ClientIdentity, intersect_scopes, require_scope
from .answering import (
    AnswerProvider,
    AnswerResult,
    EvidenceChunk,
    GeminiAnswerProvider,
    LocalExtractiveAnswerProvider,
    _query_terms,
    validate_provider_answer,
)
from .bootstrap import init_memory_home
from .catalog import (
    CATALOG_VERSION,
    DEFAULT_BATCH_READ_MAX_IDS,
    DEFAULT_BATCH_READ_PER_RECORD_CHARS,
    DEFAULT_BATCH_READ_TOTAL_CHARS,
    DEFAULT_CATALOG_PAGE_LIMIT,
    DEFAULT_OPEN_CONTEXT_MAX_BYTES,
    MAX_CATALOG_PAGE_LIMIT,
    MAX_QUERY_CHARS,
    compute_filter_hash,
    compute_scope_hash,
    serialized_utf8_bytes,
)
from .catalog_service import VALID_CATALOG_KINDS, _project_accessible, build_catalog_page
from .config import MemoryConfig
from .consolidation import ConsolidationProvider, StubConsolidationProvider
from .documents import (
    DEFAULT_READ_DOC_MAX_CHARS,
    MAX_READ_DOC_MAX_CHARS,
    archive_attachment_revision,
    delete_document_artifacts,
    invalidate_extraction_cache,
    normalize_source_key,
    read_extraction_cache,
    slice_text_bounded,
)
from .errors import MemoryServiceError
from .frontmatter import content_hash, render_markdown
from .ids import canonical_json_bytes, canonical_request_hash, new_id, sha256_bytes, sha256_text, utc_now, utc_now_iso
from .index import MemoryIndex, scope_permitted
from .journal import FileMutationOp, MutationJournal
from .schemas import SchemaRegistry
from .scopes import AreaRegistry, normalize_scope_id, sanitize_subpath
from .sync_service import SyncService
from .storage import (
    atomic_write_bytes,
    atomic_write_json,
    atomic_write_text,
    ensure_within,
    event_record_path,
    record_vault_path,
)
from .tasks import (
    check_dependency_cycles,
    render_area_tasks_markdown,
    render_today_markdown,
    validate_task_transition,
)
from .views import build_bootstrap_packet, render_owner_summary_markdown
from .vault_terminal import handler as vault_handler

MEMORY_UPDATE_ALLOWLIST = frozenset(
    {"title", "body", "status", "valid_from", "valid_until", "occurred_at", "relations", "sources"}
)
TASK_UPDATE_ALLOWLIST = frozenset(
    {
        "title",
        "body",
        "status",
        "priority",
        "scheduled_date",
        "due_date",
        "blocked_reason",
        "depends_on",
        "relations",
        "sources",
    }
)
MUTATING_OPERATIONS = frozenset(
    {
        "start_session",
        "append_events",
        "create_memory",
        "update_memory",
        "create_task",
        "update_task",
        "ingest_document",
        "sync_document",
        "end_session",
        "archive_record",
        "forget_record",
        "register_area",
        "vault_write", "vault_mkdir", "vault_move", "vault_copy", "vault_remove", "vault_rmdir",
    }
)

_WHITESPACE_RE = re.compile(r"\s+")


def _norm_ws(text: str) -> str:
    return _WHITESPACE_RE.sub(" ", text).strip()


class MemoryCore:
    """Single-process application core shared by HTTP, MCP, CLI, and import adapters."""

    def __init__(
        self,
        config: MemoryConfig,
        *,
        provider: ConsolidationProvider | None = None,
        answer_provider: AnswerProvider | None = None,
        auto_init: bool = True,
    ) -> None:
        self.config = config
        if auto_init:
            init_memory_home(config)
        self.areas = AreaRegistry(config)
        self.schemas = SchemaRegistry(config.schemas_dir, fallback_dir=config.repo_schemas_dir)
        self.access = AccessPolicy(config)
        self.journal = MutationJournal(config)
        self.index = MemoryIndex(config)
        self.provider: ConsolidationProvider = provider or StubConsolidationProvider()
        self.local_answer_provider = LocalExtractiveAnswerProvider()
        self.answer_provider: AnswerProvider | None = answer_provider
        self.sync_v2 = SyncService(self)

        # Startup crash recovery before serving content (Design Section 10 & Sync v2 Section 9)
        recovery = self.journal.recover_incomplete()
        with self.journal.mutation_boundary():
            v2_recovery = self.sync_v2.journal.recover(self.config.data_root)
        if recovery["recovered"] or recovery["needs_projection"] or v2_recovery.rolled_forward or v2_recovery.projection_pending:
            self.index.rebuild_from_vault(self.config.vault_dir)
            self.refresh_derived_views()
            for mut_id in recovery["needs_projection"]:
                self.journal.mark_completed(mut_id)
            if v2_recovery.projection_pending:
                for inc in self.sync_v2.journal.list_incomplete_items():
                    if inc["item_id"] in v2_recovery.projection_pending:
                        self.sync_v2.journal.mark_items_completed(inc["batch_id"], [inc["item_id"]])
        else:
            # Always reconcile vault on clean startup so manual Obsidian notes/edits are discovered (R12)
            reconciled = self.index.reconcile_vault(self.config.vault_dir)
            if reconciled["added"] or reconciled["updated"] or reconciled["removed"]:
                self.refresh_derived_views()

        self.index.recover_abandoned_jobs()

    def close(self) -> None:
        self.sync_v2.close()
        self.index.close()

    # -- Unified Logical Dispatcher -------------------------------------------

    def dispatch(
        self,
        *,
        client: ClientIdentity,
        operation: str,
        payload: dict[str, Any] | None = None,
        context_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        """Execute a logical operation, record privacy-safe operational metrics, and return Section 9.1 envelope."""
        t0 = time.perf_counter()
        request_id = new_id("req")
        inp = payload or {}
        warnings: list[str] = []
        active_scopes: list[str] = list(client.allowed_scopes)
        req_bytes = serialized_utf8_bytes(inp) if isinstance(inp, (dict, list, str, int, float, bool)) else 0
        response: dict[str, Any]
        error_code: str | None = None

        try:
            if not isinstance(inp, dict):
                raise MemoryServiceError("validation_failed", "Operation input must be a JSON object")

            # Enforce restricted client operation allowlists (T09: sync-only tokens rejected on generic v1 tools)
            if client.allowed_operations is not None and operation not in client.allowed_operations:
                raise MemoryServiceError("forbidden", f"Client credential is not permitted to call '{operation}'")

            if operation == "open_context":
                data = self.open_context(client=client, payload=inp)
                active_scopes = list(data.get("allowed_scopes") or active_scopes)
                response = {
                    "request_id": request_id,
                    "ok": True,
                    "data": data,
                    "policy_version": self.config.policy_version,
                    "warnings": warnings,
                }
            else:
                # Always validate context & current credential permissions FIRST (R01, R02)
                ctx = self._require_context(client, context_id)
                active_scopes = list(ctx["allowed_scopes"])
                handler = self._HANDLERS.get(operation)
                if handler is None:
                    raise MemoryServiceError("validation_failed", f"Unknown operation: {operation}")

                if operation not in MUTATING_OPERATIONS:
                    data = handler(self, client=client, ctx=ctx, payload=inp, warnings=warnings)
                    response = {
                        "request_id": request_id,
                        "ok": True,
                        "data": data,
                        "policy_version": self.config.policy_version,
                        "warnings": warnings,
                    }
                else:
                    # Mutating operation: check write permission and mandatory idempotency_key
                    if not client.can_write:
                        raise MemoryServiceError("authentication_required", "Client credential is read-only")
                    if not idempotency_key or not isinstance(idempotency_key, str) or not idempotency_key.strip():
                        raise MemoryServiceError(
                            "validation_failed",
                            f"idempotency_key is mandatory for operation '{operation}'",
                        )

                    req_hash = canonical_request_hash(operation, inp)

                    # Fast-path unlocked check (enforces current context scope on cached results: F08)
                    cached = self._check_idempotency_receipt(
                        client.client_id, idempotency_key, operation, req_hash, ctx["allowed_scopes"]
                    )
                    if cached is not None:
                        response = cached
                    else:
                        # Coordinated mutation boundary prevents concurrent duplicates (R08) and recovers
                        # committed journal entries even if crash occurred before record_response or save_idempotency (R09, F04)
                        with self.journal.mutation_boundary():
                            cached_locked = self._check_idempotency_locked(
                                client.client_id, idempotency_key, operation, req_hash, ctx["allowed_scopes"]
                            )
                            if cached_locked is not None:
                                response = cached_locked
                            else:
                                data = handler(
                                    self,
                                    client=client,
                                    ctx=ctx,
                                    payload=inp,
                                    warnings=warnings,
                                    idempotency_meta={
                                        "client_id": client.client_id,
                                        "idempotency_key": idempotency_key,
                                        "request_hash": req_hash,
                                    },
                                )
                                response = {
                                    "request_id": request_id,
                                    "ok": True,
                                    "data": data,
                                    "policy_version": self.config.policy_version,
                                    "warnings": warnings,
                                }
                                mut_scope = self._infer_mutation_scope(operation, inp, data)
                                mut_id = data.get("mutation_id")
                                if isinstance(mut_id, str):
                                    self.journal.record_response(mut_id, response)
                                self.index.save_idempotency(
                                    client_id=client.client_id,
                                    key=idempotency_key,
                                    operation=operation,
                                    request_hash=req_hash,
                                    response=response,
                                    scope_id=mut_scope,
                                )

        except MemoryServiceError as exc:
            error_code = exc.code
            response = {
                "request_id": request_id,
                "ok": False,
                "error": exc.to_dict(),
                "policy_version": self.config.policy_version,
                "warnings": warnings,
            }

        self._record_dispatch_metric(
            operation=operation,
            client_id=client.client_id,
            scope_ids=active_scopes,
            elapsed_ms=(time.perf_counter() - t0) * 1000.0,
            request_bytes=req_bytes,
            response=response,
            error_code=error_code,
        )
        return response

    def _record_dispatch_metric(
        self,
        *,
        operation: str,
        client_id: str,
        scope_ids: list[str],
        elapsed_ms: float,
        request_bytes: int,
        response: dict[str, Any],
        error_code: str | None,
    ) -> None:
        """Record a content-free OperationMetric. Failure here must never fail the caller's operation."""
        try:
            resp_bytes = serialized_utf8_bytes(response)
            est_tokens = int(math.ceil(resp_bytes / 4.0)) if resp_bytes > 0 else 0
            data = response.get("data") if isinstance(response.get("data"), dict) else {}

            result_count: int | None = None
            evidence_chars: int | None = None
            truncated = False
            provider: str | None = None
            model: str | None = None
            prov_in: int | None = None
            prov_out: int | None = None
            prov_tot: int | None = None
            prov_cache: int | None = None
            prov_lat: float | None = None

            if operation == "open_context":
                cat = (data.get("bootstrap") or {}).get("catalog") or {}
                diag = cat.get("diagnostics") or {}
                result_count = diag.get("returned_count")
                truncated = bool(diag.get("truncated", False))
            elif operation == "catalog_page":
                diag = data.get("diagnostics") or {}
                result_count = diag.get("returned_count")
                truncated = bool(diag.get("truncated", False))
            elif operation == "search_memory":
                result_count = data.get("total")
            elif operation == "read_records":
                result_count = data.get("succeeded_count")
                truncated = bool(data.get("truncated", False))
            elif operation in ("read_page", "read_document"):
                result_count = 1 if response.get("ok") else 0
                truncated = bool(data.get("truncated", False))
            elif operation == "answer_memory":
                diag = data.get("diagnostics") or {}
                result_count = diag.get("evidence_count")
                evidence_chars = diag.get("evidence_chars")
                truncated = bool(data.get("truncated", False))
                provider = data.get("provider")
                model = data.get("model")
                prov_lat = diag.get("provider_latency_ms")
                usage = data.get("usage") or {}
                if isinstance(usage, dict):
                    prov_in = usage.get("provider_input_tokens")
                    prov_out = usage.get("provider_output_tokens")
                    prov_tot = usage.get("provider_total_tokens")
                    prov_cache = usage.get("provider_cache_tokens")

            if response.get("ok"):
                if isinstance(data.get("provider_error"), dict):
                    outcome = "provider_error"
                else:
                    outcome = "ok"
            else:
                code = error_code or str((response.get("error") or {}).get("code") or "processing_failed")
                if code in ("authentication_required", "context_required", "context_expired", "metrics_forbidden", "external_processing_not_allowed"):
                    outcome = "authorization_error"
                elif code in ("validation_failed", "invalid_detail_level", "invalid_query", "document_cursor_invalid", "source_key_invalid", "document_hash_mismatch"):
                    outcome = "validation_error"
                elif code in ("answer_provider_unavailable", "answer_validation_failed"):
                    outcome = "provider_error"
                elif code == "not_found_or_unavailable":
                    outcome = "not_found"
                elif code in ("revision_conflict", "idempotency_conflict", "source_conflict", "document_revision_conflict"):
                    outcome = "conflict"
                else:
                    outcome = "processing_error"

            self.index.record_operation_metric(
                metric_id=new_id("met"),
                recorded_at=utc_now_iso(),
                operation=operation,
                client_id=client_id,
                scope_ids=scope_ids,
                elapsed_ms=elapsed_ms,
                request_bytes=request_bytes,
                response_bytes=resp_bytes,
                result_count=result_count,
                evidence_chars=evidence_chars,
                truncated=truncated,
                estimated_response_tokens=est_tokens,
                provider=provider,
                model=model,
                provider_input_tokens=prov_in,
                provider_output_tokens=prov_out,
                provider_total_tokens=prov_tot,
                provider_cache_tokens=prov_cache,
                provider_latency_ms=prov_lat,
                outcome=outcome,
            )
        except Exception as exc:
            print(f"ai-memory telemetry warning ({operation}): {type(exc).__name__}", file=sys.stderr)

    def usage_metrics(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        """Owner/admin-only aggregate usage telemetry and optional retention compaction (WP4)."""
        if "*" not in client.allowed_scopes or "*" not in ctx["allowed_scopes"]:
            raise MemoryServiceError(
                "metrics_forbidden",
                "usage_metrics requires owner/admin permissions ('*' scope)",
            )
        date_from = payload.get("date_from")
        date_to = payload.get("date_to")
        operation = payload.get("operation")
        interval = str(payload.get("interval") or "total").strip().lower()
        if interval not in ("total", "day"):
            raise MemoryServiceError("validation_failed", "'interval' must be 'total' or 'day'")
        if date_from is not None and (not isinstance(date_from, str) or not date_from.strip()):
            raise MemoryServiceError("validation_failed", "'date_from' must be an ISO date/timestamp string")
        if date_to is not None and (not isinstance(date_to, str) or not date_to.strip()):
            raise MemoryServiceError("validation_failed", "'date_to' must be an ISO date/timestamp string")
        if operation is not None and (not isinstance(operation, str) or not operation.strip()):
            raise MemoryServiceError("validation_failed", "'operation' must be a non-empty string")

        compaction: dict[str, int] | None = None
        if payload.get("run_compaction"):
            retention_days = payload.get("retention_days", self.config.metrics_retention_days)
            if not isinstance(retention_days, int) or isinstance(retention_days, bool) or retention_days < 0:
                raise MemoryServiceError("validation_failed", "'retention_days' must be a non-negative integer")
            cutoff = (utc_now() - timedelta(days=retention_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
            compaction = self.index.compact_operation_metrics(cutoff_iso=cutoff)

        report = self.index.query_usage_metrics(
            date_from=date_from.strip() if isinstance(date_from, str) else None,
            date_to=date_to.strip() if isinstance(date_to, str) else None,
            operation=operation.strip() if isinstance(operation, str) else None,
            interval=interval,
        )
        report["retention_days"] = self.config.metrics_retention_days
        if compaction is not None:
            report["compaction"] = compaction
        return report

    def _infer_mutation_scope(self, operation: str, inp: dict[str, Any], data: dict[str, Any]) -> str | None:
        for src in (data, inp):
            val = src.get("scope_id") or src.get("slug")
            if isinstance(val, str) and val.strip():
                return val.strip().lower()
        rec_id = data.get("record_id") or data.get("session_id") or data.get("document_id") or inp.get("record_id") or inp.get("session_id")
        if isinstance(rec_id, str):
            return self._resolve_source_scope(rec_id)
        return None

    def _authorize_cached_scope(self, receipt_scope: str | None, allowed_scopes: list[str]) -> None:
        """Ensure a cached or recovered mutation outcome is permitted in the caller's current context (F08)."""
        if receipt_scope and not scope_permitted(receipt_scope, allowed_scopes):
            raise MemoryServiceError(
                "not_found_or_unavailable",
                "Operation result is not accessible in the current context",
            )

    def _check_idempotency_receipt(
        self, client_id: str, key: str, operation: str, req_hash: str, allowed_scopes: list[str]
    ) -> dict[str, Any] | None:
        existing = self.index.get_idempotency(client_id, key)
        if existing is not None:
            if existing["request_hash"] != req_hash or existing["operation"] != operation:
                raise MemoryServiceError(
                    "idempotency_conflict",
                    "Idempotency key already used with a different operation or payload",
                )
            self._authorize_cached_scope(existing.get("scope_id"), allowed_scopes)
            return json.loads(existing["response_json"])
        return None

    def _check_idempotency_locked(
        self, client_id: str, key: str, operation: str, req_hash: str, allowed_scopes: list[str]
    ) -> dict[str, Any] | None:
        # 1. Direct SQLite check (bypasses any test hook on get_idempotency to prevent barrier deadlock)
        with self.index._lock:
            row = self.index._conn.execute(
                "SELECT * FROM idempotency_receipts WHERE client_id = ? AND idempotency_key = ?",
                (client_id, key),
            ).fetchone()
        if row is not None:
            if row["request_hash"] != req_hash or row["operation"] != operation:
                raise MemoryServiceError(
                    "idempotency_conflict",
                    "Idempotency key already used with a different operation or payload",
                )
            self._authorize_cached_scope(row["scope_id"], allowed_scopes)
            return json.loads(row["response_json"])

        # 2. Durable journal fallback (R09 & F04: recovers even if crash occurred before record_response)
        j_entry = self.journal.find_by_idempotency(client_id, key)
        if j_entry is not None:
            if j_entry.get("request_hash") != req_hash or j_entry.get("operation") != operation:
                raise MemoryServiceError(
                    "idempotency_conflict",
                    "Idempotency key already committed with a different operation or payload",
                )
            meta = j_entry.get("metadata") or {}
            mut_scope = meta.get("scope_id")
            recovered_resp = j_entry.get("response")
            if not isinstance(recovered_resp, dict):
                # Reconstruct durable outcome from committed journal metadata & disk state (F04)
                self.index.reconcile_vault(self.config.vault_dir)
                reconstructed_data: dict[str, Any] = {"mutation_id": j_entry["mutation_id"], "recovered": True}
                for field in ("record_id", "session_id", "document_id", "scope_id", "path", "sha256", "archived"):
                    if meta.get(field) is not None:
                        reconstructed_data[field] = meta[field]
                rid = meta.get("record_id") or meta.get("session_id") or meta.get("document_id")
                if isinstance(rid, str):
                    rec = self.index.get_record(rid)
                    if rec is not None:
                        reconstructed_data["revision"] = rec["revision"]
                        reconstructed_data["status"] = rec["status"]
                        mut_scope = mut_scope or rec["scope_id"]
                recovered_resp = {
                    "request_id": new_id("req"),
                    "ok": True,
                    "data": reconstructed_data,
                    "policy_version": self.config.policy_version,
                    "warnings": ["Recovered committed outcome from mutation journal"],
                }
                self.journal.record_response(j_entry["mutation_id"], recovered_resp)

            self.index.save_idempotency(
                client_id=client_id,
                key=key,
                operation=operation,
                request_hash=req_hash,
                response=recovered_resp,
                scope_id=mut_scope,
            )
            self._authorize_cached_scope(mut_scope, allowed_scopes)
            return recovered_resp
        return None

    # -- Context & Access -----------------------------------------------------

    def _require_context(self, client: ClientIdentity, context_id: str | None) -> dict[str, Any]:
        if not context_id:
            raise MemoryServiceError("context_required", "Active context_id from open_context is required")
        ctx = self.index.get_context(context_id)
        if ctx is None or ctx["client_id"] != client.client_id:
            raise MemoryServiceError("context_required", "Unknown or unauthorized context_id")
        expires = datetime.fromisoformat(ctx["expires_at"].replace("Z", "+00:00"))
        if utc_now() >= expires:
            raise MemoryServiceError("context_expired", "Application context has expired; call open_context again")
        if ctx["policy_version"] != self.config.policy_version:
            raise MemoryServiceError(
                "policy_refresh_required",
                "Policy version changed; call open_context to refresh operating rules",
            )
        # Always intersect saved context scopes with the credential's CURRENT scopes (R01)
        effective_scopes = intersect_scopes(client.allowed_scopes, ctx["allowed_scopes"])
        if not effective_scopes:
            raise MemoryServiceError(
                "authentication_required",
                "Current credential no longer permits any scopes in this context",
            )
        active = dict(ctx)
        active["allowed_scopes"] = effective_scopes
        return active

    def open_context(self, *, client: ClientIdentity, payload: dict[str, Any]) -> dict[str, Any]:
        purpose = str(payload.get("purpose") or "").strip()
        if not purpose:
            raise MemoryServiceError("validation_failed", "open_context requires a non-empty 'purpose'")
        requested_scopes = payload.get("scopes")
        if requested_scopes is not None and not isinstance(requested_scopes, list):
            raise MemoryServiceError("validation_failed", "'scopes' must be a list of scope IDs")
        project_id = payload.get("project_id")
        if project_id is not None and (not isinstance(project_id, str) or not project_id.strip()):
            raise MemoryServiceError("validation_failed", "'project_id' must be a non-empty string when provided")
        project_id = project_id.strip() if isinstance(project_id, str) else None

        raw_detail = payload.get("detail_level", "compact")
        if not isinstance(raw_detail, str) or raw_detail not in ("compact", "expanded"):
            raise MemoryServiceError(
                "invalid_detail_level",
                "'detail_level' must be 'compact' or 'expanded'",
            )
        detail_level = raw_detail

        default_cat_limit = (
            self.config.compact_catalog_limit
            if detail_level == "compact"
            else self.config.expanded_catalog_limit
        )
        default_max_bytes = (
            self.config.compact_open_context_max_bytes
            if detail_level == "compact"
            else self.config.expanded_open_context_max_bytes
        )

        raw_cat_limit = payload.get("catalog_limit", default_cat_limit)
        if not isinstance(raw_cat_limit, int) or isinstance(raw_cat_limit, bool) or raw_cat_limit < 1 or raw_cat_limit > MAX_CATALOG_PAGE_LIMIT:
            raise MemoryServiceError(
                "validation_failed",
                f"'catalog_limit' must be an integer between 1 and {MAX_CATALOG_PAGE_LIMIT}",
            )
        include_note_catalog = bool(payload.get("include_note_catalog", False))
        include_archived = bool(payload.get("include_archived", False))
        raw_max_bytes = payload.get("max_bytes", default_max_bytes)
        if not isinstance(raw_max_bytes, int) or isinstance(raw_max_bytes, bool) or raw_max_bytes < 1:
            raise MemoryServiceError("validation_failed", "'max_bytes' must be a positive integer")
        max_bytes = raw_max_bytes

        effective_scopes = intersect_scopes(client.allowed_scopes, requested_scopes)
        if not effective_scopes:
            raise MemoryServiceError(
                "validation_failed",
                "Requested scopes have no intersection with credential permissions",
            )

        now = utc_now()
        expires = now + timedelta(seconds=self.config.context_ttl_seconds)
        ctx = {
            "context_id": new_id("ctx"),
            "client_id": client.client_id,
            "allowed_scopes": effective_scopes,
            "purpose": purpose,
            "project_id": project_id,
            "policy_version": self.config.policy_version,
            "created_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "expires_at": expires.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        self.index.save_context(ctx)

        packet = build_bootstrap_packet(
            config=self.config,
            index=self.index,
            allowed_scopes=effective_scopes,
            project_id=project_id,
            areas_registry=self.areas,
            ctx=ctx,
            detail_level=detail_level,
            catalog_limit=raw_cat_limit,
            include_note_catalog=include_note_catalog,
            include_archived=include_archived,
            max_bytes=max_bytes,
        )
        return {
            "context_id": ctx["context_id"],
            "allowed_scopes": effective_scopes,
            "policy_version": ctx["policy_version"],
            "expires_at": ctx["expires_at"],
            "bootstrap_mode": detail_level,
            "bootstrap": packet,
        }

    # -- Sessions & Event Capture ---------------------------------------------

    def start_session(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        app_label = str(payload.get("source_application") or "").strip()
        coverage = str(payload.get("capture_coverage") or "").strip()
        scope_id = normalize_scope_id(str(payload.get("scope_id") or ctx["allowed_scopes"][0]))
        project_id = payload.get("project_id") or ctx.get("project_id")
        known_gaps = payload.get("known_gaps") or []

        if not app_label:
            raise MemoryServiceError("validation_failed", "start_session requires 'source_application'")
        require_scope(scope_id, ctx["allowed_scopes"])

        ses_id = new_id("ses")
        now = utc_now_iso()
        title = str(payload.get("title") or f"Session {app_label} {now[:10]}")
        meta = {
            "schema_version": "1.0",
            "id": ses_id,
            "type": "session",
            "context_id": ctx["context_id"],
            "source_application": app_label,
            "scope_id": scope_id,
            "project_id": project_id,
            "title": title,
            "revision": 1,
            "started_at": now,
            "ended_at": None,
            "capture_coverage": coverage,
            "known_gaps": known_gaps,
            "processing_checkpoint": 0,
            "handoff_summary_id": None,
        }
        self.schemas.validate("session", meta)

        body = (
            f"# {title}\n\n"
            f"## Capture Coverage\n- Coverage: `{coverage}`\n"
            f"- Source application: `{app_label}`\n"
        )
        rendered = render_markdown(meta, body)
        target_path = self._resolve_record_path(
            kind="session", scope_id=scope_id, record_id=ses_id, title=title, folder=payload.get("folder")
        )
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="start_session",
            ops=[FileMutationOp(path=target_path, action="write", after_content=rendered)],
            metadata={"session_id": ses_id, "scope_id": scope_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=ses_id,
            kind="session",
            meta=meta,
            body=body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "session_id": ses_id,
            "scope_id": scope_id,
            "capture_coverage": coverage,
            "revision": 1,
            "mutation_id": entry["mutation_id"],
        }

    def append_events(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        session_id = str(payload.get("session_id") or "").strip()
        events = payload.get("events")
        if not session_id:
            raise MemoryServiceError("validation_failed", "append_events requires 'session_id'")
        if not isinstance(events, list) or not events:
            raise MemoryServiceError("validation_failed", "append_events requires a non-empty 'events' array")
        if len(events) > self.config.max_event_batch_size:
            raise MemoryServiceError(
                "validation_failed",
                f"Event batch exceeds max size ({self.config.max_event_batch_size})",
            )

        ses_rec = self.index.get_record(session_id)
        if ses_rec is None or ses_rec["kind"] != "session":
            raise MemoryServiceError("not_found_or_unavailable", "Session not found or unavailable")
        require_scope(ses_rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        accepted_ids: list[str] = []
        duplicate_ids: list[str] = []
        skipped_tombstoned: list[str] = []

        existing_count = len(self.index.list_session_events(session_id))
        for idx, item in enumerate(events):
            if not isinstance(item, dict):
                raise MemoryServiceError("validation_failed", f"Event at index {idx} must be an object")
            content = str(item.get("content") or "")
            if len(content) > self.config.max_body_chars:
                raise MemoryServiceError("validation_failed", "Event content exceeds max length")

            source_event_id = item.get("source_event_id")
            speaker = str(item.get("speaker") or "")
            event_type = str(item.get("event_type") or "message")
            c_hash = sha256_text(f"{speaker}|{event_type}|{content}")

            if source_event_id and self.index.is_tombstoned(fingerprint=f"src:{client.client_id}:{source_event_id}"):
                skipped_tombstoned.append(str(source_event_id))
                warnings.append(f"Skipped previously forgotten source_event_id '{source_event_id}'")
                continue

            if source_event_id:
                prior = self.index.find_event_by_source(client.client_id, str(source_event_id))
                if prior is not None:
                    if prior["content_hash"] != c_hash:
                        raise MemoryServiceError(
                            "source_conflict",
                            f"source_event_id '{source_event_id}' already exists with different content",
                        )
                    duplicate_ids.append(prior["id"])
                    continue

            evt_id = new_id("evt")
            recorded_at = utc_now_iso()
            evt_doc = {
                "schema_version": "1.0",
                "id": evt_id,
                "session_id": session_id,
                "scope_id": ses_rec["scope_id"],
                "source_application": ses_rec["metadata"]["source_application"],
                "source_event_id": str(source_event_id) if source_event_id is not None else None,
                "sequence": int(item.get("sequence", existing_count + idx)),
                "speaker": speaker,
                "event_type": event_type,
                "recorded_at": recorded_at,
                "occurred_at": item.get("occurred_at"),
                "content": content,
                "attachment_ids": list(item.get("attachment_ids") or []),
                "source_reference": item.get("source_reference"),
            }
            self.schemas.validate("event", evt_doc)

            evt_path = event_record_path(
                self.config, session_id=session_id, event_id=evt_id, recorded_at=recorded_at
            )
            atomic_write_json(evt_path, evt_doc)
            self.index.insert_event(evt_doc, client_id=client.client_id, c_hash=c_hash, file_path=evt_path)
            accepted_ids.append(evt_id)

        return {
            "session_id": session_id,
            "accepted_ids": accepted_ids,
            "duplicate_ids": duplicate_ids,
            "skipped_tombstoned": skipped_tombstoned,
        }

    def end_session(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        session_id = str(payload.get("session_id") or "").strip()
        if not session_id:
            raise MemoryServiceError("validation_failed", "end_session requires 'session_id'")

        final_events = payload.get("final_events")
        final_capture: dict[str, Any] | None = None
        if final_events:
            final_capture = self.append_events(
                client=client,
                ctx=ctx,
                payload={"session_id": session_id, "events": final_events},
                warnings=warnings,
            )

        ses_rec = self.index.get_record(session_id)
        if ses_rec is None or ses_rec["kind"] != "session":
            raise MemoryServiceError("not_found_or_unavailable", "Session not found or unavailable")
        require_scope(ses_rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        target_path = Path(ses_rec["file_path"])
        self._save_prior_revision(ses_rec, target_path, actor=client.client_id, reason="Session ended")

        meta = dict(ses_rec["metadata"])
        meta["ended_at"] = utc_now_iso()

        # Verify capture_coverage truthfulness against actually captured events
        ses_events = self.index.list_session_events(session_id)
        speakers = {e.get("speaker") for e in ses_events}
        gaps = list(meta.get("known_gaps") or [])
        if meta.get("capture_coverage") == "full_accessible_transcript":
            if not ses_events:
                meta["capture_coverage"] = "partial_events"
                gap_msg = "Downgraded from full_accessible_transcript: no events were captured in this session"
                if gap_msg not in gaps:
                    gaps.append(gap_msg)
                warnings.append(gap_msg)
            elif "user" not in speakers or "assistant" not in speakers:
                missing = "assistant" if "assistant" not in speakers else "user"
                meta["capture_coverage"] = "partial_events"
                gap_msg = f"Downgraded from full_accessible_transcript: no {missing} turns were captured in this session"
                if gap_msg not in gaps:
                    gaps.append(gap_msg)
                warnings.append(gap_msg)
        meta["known_gaps"] = gaps
        meta["revision"] = int(meta["revision"]) + 1
        self.schemas.validate("session", meta)

        rendered = render_markdown(meta, ses_rec["body"])
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="end_session",
            ops=[
                FileMutationOp(
                    path=target_path,
                    action="write",
                    after_content=rendered,
                    expected_before_hash=ses_rec["content_hash"],
                )
            ],
            metadata={"session_id": session_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=session_id,
            kind="session",
            meta=meta,
            body=ses_rec["body"],
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        job = self.index.enqueue_job(
            job_id=new_id("job"),
            job_type="consolidate_session",
            payload={"session_id": session_id, "scope_id": ses_rec["scope_id"]},
        )
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "session_id": session_id,
            "ended_at": meta["ended_at"],
            "capture_coverage": meta["capture_coverage"],
            "known_gaps": meta["known_gaps"],
            "final_capture": final_capture,
            "consolidation_job_id": job["job_id"],
            "mutation_id": entry["mutation_id"],
        }

    # -- Retrieval ------------------------------------------------------------

    def catalog_page(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        return build_catalog_page(
            config=self.config,
            index=self.index,
            client=client,
            ctx=ctx,
            payload=payload,
        )

    def read_records(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        """Bounded batch read with per-record authorization and aggregate size cap (Section 10.3)."""
        record_ids = payload.get("record_ids")
        if not isinstance(record_ids, list) or not record_ids:
            raise MemoryServiceError("validation_failed", "read_records requires a non-empty 'record_ids' array")
        if len(record_ids) > DEFAULT_BATCH_READ_MAX_IDS:
            raise MemoryServiceError(
                "validation_failed",
                f"read_records accepts at most {DEFAULT_BATCH_READ_MAX_IDS} record IDs per call",
            )
        per_record_chars = int(payload.get("max_chars_per_record", DEFAULT_BATCH_READ_PER_RECORD_CHARS))
        total_max_chars = int(payload.get("total_max_chars", DEFAULT_BATCH_READ_TOTAL_CHARS))
        if per_record_chars < 1 or total_max_chars < 1:
            raise MemoryServiceError("validation_failed", "max_chars_per_record and total_max_chars must be >= 1")
        per_record_chars = min(per_record_chars, self.config.max_body_chars)
        total_max_chars = min(total_max_chars, self.config.max_body_chars)

        remaining_chars = total_max_chars
        items: list[dict[str, Any]] = []
        total_chars_returned = 0
        budget_truncated = False

        for raw_id in record_ids:
            rid = str(raw_id or "").strip()
            if not rid:
                items.append(
                    {
                        "id": "",
                        "ok": False,
                        "error": MemoryServiceError("validation_failed", "Record ID must be non-empty").to_dict(),
                    }
                )
                continue
            if remaining_chars <= 0:
                budget_truncated = True
                items.append(
                    {
                        "id": rid,
                        "ok": False,
                        "error": MemoryServiceError(
                            "validation_failed",
                            "Aggregate total_max_chars budget exhausted for this batch",
                        ).to_dict(),
                    }
                )
                continue
            allowed_chars = min(per_record_chars, remaining_chars)
            try:
                page = self.read_page(
                    client=client,
                    ctx=ctx,
                    payload={"record_id": rid, "max_chars": allowed_chars},
                    warnings=warnings,
                )
                body_len = len(str(page.get("body") or ""))
                remaining_chars = max(0, remaining_chars - body_len)
                total_chars_returned += body_len
                if page.get("truncated"):
                    budget_truncated = True
                items.append({"id": rid, "ok": True, "data": page})
            except MemoryServiceError as exc:
                items.append({"id": rid, "ok": False, "error": exc.to_dict()})

        return {
            "results": items,
            "requested_count": len(record_ids),
            "succeeded_count": sum(1 for i in items if i["ok"]),
            "total_chars": total_chars_returned,
            "truncated": budget_truncated,
        }

    def search_memory(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        query = str(payload.get("query") or "")
        kind = payload.get("kind")
        project_id = payload.get("project_id")
        if project_id is not None and (not isinstance(project_id, str) or not project_id.strip()):
            raise MemoryServiceError("validation_failed", "project_id must be a non-empty string when provided")
        project_id = project_id.strip() if isinstance(project_id, str) else None
        include_archived = bool(payload.get("include_archived", False))
        limit = min(int(payload.get("limit", 20)), self.config.max_search_limit)
        if limit < 1:
            raise MemoryServiceError("validation_failed", "limit must be >= 1")

        filter_scopes = payload.get("scopes")
        effective_scopes = (
            intersect_scopes(ctx["allowed_scopes"], filter_scopes) if filter_scopes else ctx["allowed_scopes"]
        )
        if not effective_scopes or not _project_accessible(self.index, project_id, effective_scopes):
            return {"results": [], "total": 0}

        rows = self.index.search_records(
            query=query,
            permitted_scopes=effective_scopes,
            kind=kind,
            project_id=project_id,
            include_archived=include_archived,
            limit=limit,
        )
        results = [
            {
                "id": r["id"],
                "kind": r["kind"],
                "type": r["record_type"],
                "scope_id": r["scope_id"],
                "title": r["title"],
                "status": r["status"],
                "revision": r["revision"],
                "excerpt": r.get("excerpt", ""),
                "sources": self._filter_sources_for_scope(r["metadata"].get("sources", []), ctx["allowed_scopes"]),
                "updated_at": r["updated_at"],
            }
            for r in rows
        ]
        return {"results": results, "total": len(results)}

    def answer_memory(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        """Local-first grounded query answering with optional strictly scope-gated Gemini synthesis (WP3)."""
        t0 = time.perf_counter()
        raw_query = payload.get("query")
        if not isinstance(raw_query, str) or not raw_query.strip():
            raise MemoryServiceError("invalid_query", "answer_memory requires a non-empty 'query'")
        query = raw_query.strip()
        if len(query) > MAX_QUERY_CHARS:
            raise MemoryServiceError("invalid_query", f"query exceeds max length ({MAX_QUERY_CHARS})")

        raw_provider = payload.get("provider", "local")
        if not isinstance(raw_provider, str) or raw_provider not in ("local", "gemini"):
            raise MemoryServiceError("validation_failed", "'provider' must be 'local' or 'gemini'")
        provider_name = raw_provider

        raw_limit = payload.get("limit", self.config.answer_default_limit)
        if not isinstance(raw_limit, int) or isinstance(raw_limit, bool) or raw_limit < 1:
            raise MemoryServiceError("validation_failed", "'limit' must be an integer >= 1")
        limit = min(raw_limit, self.config.answer_max_limit)

        raw_ev_chars = payload.get("max_evidence_chars", self.config.answer_default_evidence_chars)
        if not isinstance(raw_ev_chars, int) or isinstance(raw_ev_chars, bool) or raw_ev_chars < 256:
            raise MemoryServiceError("validation_failed", "'max_evidence_chars' must be an integer >= 256")
        max_evidence_chars = min(raw_ev_chars, self.config.answer_max_evidence_chars)

        project_id = payload.get("project_id")
        if project_id is not None and (not isinstance(project_id, str) or not project_id.strip()):
            raise MemoryServiceError("validation_failed", "'project_id' must be a non-empty string when provided")
        project_id = project_id.strip() if isinstance(project_id, str) else None

        raw_kinds = payload.get("kinds")
        if raw_kinds is None:
            kinds = ["memory", "task", "project", "document"]
        else:
            if not isinstance(raw_kinds, list) or not raw_kinds:
                raise MemoryServiceError("validation_failed", "'kinds' must be a non-empty list")
            kinds = sorted(set(str(k).strip().lower() for k in raw_kinds if str(k).strip()))
            invalid_k = set(kinds) - VALID_CATALOG_KINDS
            if invalid_k:
                raise MemoryServiceError("validation_failed", f"Unsupported kinds: {sorted(invalid_k)}")

        filter_scopes = payload.get("scopes")
        if filter_scopes is not None and not isinstance(filter_scopes, list):
            raise MemoryServiceError("validation_failed", "'scopes' must be a list of scope IDs")
        effective_scopes = (
            intersect_scopes(ctx["allowed_scopes"], filter_scopes) if filter_scopes else list(ctx["allowed_scopes"])
        )

        # Pre-check external Gemini gate when caller explicitly asks for Gemini
        approved_answer_scopes: tuple[str, ...] = ()
        if provider_name == "gemini":
            if isinstance(self.answer_provider, GeminiAnswerProvider):
                approved_answer_scopes = self.answer_provider.allowed_answer_scopes
            elif self.config.gemini_answer_scopes:
                approved_answer_scopes = self.config.gemini_answer_scopes
            if not approved_answer_scopes or "*" in approved_answer_scopes:
                raise MemoryServiceError(
                    "external_processing_not_allowed",
                    "Gemini answering is disabled; configure explicit non-wildcard AI_MEMORY_GEMINI_ANSWER_SCOPES",
                )
            if self.answer_provider is None:
                raise MemoryServiceError(
                    "answer_provider_unavailable",
                    "Gemini answer provider is not configured on this server",
                    retryable=True,
                )

        if not effective_scopes or not _project_accessible(self.index, project_id, effective_scopes):
            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
            return {
                "answer": "No matching permitted records were found for this query.",
                "evidence_status": "none",
                "citations": [],
                "related_record_ids": [],
                "missing_information": "No permitted records matched in the active scopes.",
                "next_step": "Broaden query terms or verify scope/project selection.",
                "provider": "local",
                "model": self.local_answer_provider.model_name,
                "truncated": False,
                "diagnostics": {
                    "candidate_count": 0,
                    "evidence_count": 0,
                    "evidence_chars": 0,
                    "pending_document_ids": [],
                    "failed_document_ids": [],
                    "elapsed_ms": elapsed_ms,
                },
            }

        terms = _query_terms(query)
        rec_kinds = [k for k in kinds if k != "note"]
        candidates: list[dict[str, Any]] = []
        if rec_kinds:
            candidates.extend(
                self.index.search_records_for_answer(
                    terms=terms,
                    permitted_scopes=effective_scopes,
                    kinds=rec_kinds,
                    project_id=project_id,
                    include_archived=False,
                    limit=limit,
                )
            )
        if "note" in kinds and len(candidates) < limit:
            note_rows = self.index.query_catalog_notes(
                permitted_scopes=effective_scopes,
                project_id=project_id,
                query=" ".join(terms) if terms else query,
                limit=max(1, limit - len(candidates)),
            )
            candidates.extend(note_rows)
        candidates = candidates[:limit]

        # Build bounded evidence chunks via internal authorized read paths
        evidence: list[EvidenceChunk] = []
        pending_doc_ids: list[str] = []
        failed_doc_ids: list[str] = []
        related_ids: list[str] = []
        remaining_chars = max_evidence_chars
        clipped = False

        for cand in candidates:
            if remaining_chars <= 0:
                clipped = True
                break
            cid = cand["id"]
            ckind = cand["kind"]
            cscope = cand["scope_id"]
            if not scope_permitted(cscope, effective_scopes):
                continue

            if ckind == "note":
                note_path_rel = str(cand.get("path") or "").lstrip("/")
                if not note_path_rel:
                    continue
                abs_note = ensure_within(self.config.vault_dir, self.config.vault_dir / note_path_rel)
                if not abs_note.is_file() or abs_note.is_symlink():
                    continue
                raw_text = abs_note.read_text(encoding="utf-8", errors="replace")
                chunk_text = raw_text[:remaining_chars]
                if len(raw_text) > remaining_chars:
                    clipped = True
                remaining_chars -= len(chunk_text)
                evidence.append(
                    EvidenceChunk(
                        record_id=cid,
                        kind="note",
                        scope_id=cscope,
                        title=cand["title"],
                        status=cand.get("status", "current"),
                        revision=1,
                        text=chunk_text,
                        updated_at=cand.get("updated_at", ""),
                    )
                )
                if len(related_ids) < 5:
                    related_ids.append(cid)
                continue

            # Reconcile canonical record file so updated revisions/hashes are always respected
            rec = self.index.reconcile_record_file(cid)
            if rec is None or not scope_permitted(rec["scope_id"], effective_scopes):
                continue
            filtered_sources = self._filter_sources_for_scope(
                rec["metadata"].get("sources", []), ctx["allowed_scopes"]
            )

            if ckind == "document":
                ext_status = str(rec["metadata"].get("extraction_status") or "pending")
                if ext_status == "pending":
                    pending_doc_ids.append(cid)
                    if len(related_ids) < 5:
                        related_ids.append(cid)
                    continue
                if ext_status in ("failed", "skipped"):
                    failed_doc_ids.append(cid)
                    if len(related_ids) < 5:
                        related_ids.append(cid)
                    continue
                try:
                    doc_read = self.read_document(
                        client=client,
                        ctx=ctx,
                        payload={"document_id": cid, "page": 1, "max_chars": min(remaining_chars, MAX_READ_DOC_MAX_CHARS)},
                        warnings=warnings,
                    )
                    doc_text = str(doc_read.get("text") or "")
                    if doc_read.get("truncated") or doc_read.get("has_more"):
                        clipped = True
                    remaining_chars -= len(doc_text)
                    evidence.append(
                        EvidenceChunk(
                            record_id=cid,
                            kind="document",
                            scope_id=rec["scope_id"],
                            title=rec["title"],
                            status=ext_status,
                            revision=int(rec["revision"]),
                            text=doc_text,
                            page=int(doc_read.get("page", 1)),
                            source_refs=filtered_sources,
                            updated_at=rec["updated_at"],
                            extraction_status=ext_status,
                        )
                    )
                    if len(related_ids) < 5:
                        related_ids.append(cid)
                except MemoryServiceError as exc:
                    if exc.code == "document_processing":
                        pending_doc_ids.append(cid)
                    else:
                        failed_doc_ids.append(cid)
                    if len(related_ids) < 5:
                        related_ids.append(cid)
                continue

            # Memory / task / project / session: use reconciled body bounded by remaining_chars
            body = str(rec.get("body") or "")
            chunk_text = body[:remaining_chars]
            if len(body) > remaining_chars:
                clipped = True
            remaining_chars -= len(chunk_text)
            evidence.append(
                EvidenceChunk(
                    record_id=cid,
                    kind=ckind,
                    scope_id=rec["scope_id"],
                    title=rec["title"],
                    status=rec["status"],
                    revision=int(rec["revision"]),
                    text=chunk_text,
                    source_refs=filtered_sources,
                    updated_at=rec["updated_at"],
                )
            )
            if len(related_ids) < 5:
                related_ids.append(cid)

        evidence_chars = sum(len(ch.text) for ch in evidence)
        policy = {
            "max_answer_chars": self.config.answer_max_response_chars,
            "pending_document_ids": pending_doc_ids,
            "failed_document_ids": failed_doc_ids,
            "clipped": clipped,
        }

        provider_error: dict[str, Any] | None = None
        result: AnswerResult

        if provider_name == "gemini" and evidence:
            # Verify EVERY selected evidence chunk's scope before sending anything externally
            approved_list = list(approved_answer_scopes)
            for ch in evidence:
                if not scope_permitted(ch.scope_id, approved_list):
                    raise MemoryServiceError(
                        "external_processing_not_allowed",
                        f"External Gemini answering is not approved for evidence scope '{ch.scope_id}'",
                    )
            try:
                assert self.answer_provider is not None
                raw_res = self.answer_provider.answer(query=query, evidence=evidence, policy=policy)
                # Double-check validation at core boundary too (defense-in-depth for custom providers)
                validate_provider_answer(
                    raw_payload={
                        "answer": raw_res.answer,
                        "citations": raw_res.citations,
                        "evidence_status": raw_res.evidence_status,
                        "missing_information": raw_res.missing_information,
                    },
                    evidence=evidence,
                    max_answer_chars=self.config.answer_max_response_chars,
                )
                result = raw_res
            except MemoryServiceError as exc:
                if exc.code == "external_processing_not_allowed":
                    raise
                provider_error = {"code": exc.code, "message": "External answer provider error; fell back to local answer"}
                warnings.append("External answer provider failed; returned local extractive answer")
                result = self.local_answer_provider.answer(query=query, evidence=evidence, policy=policy)
            except Exception as exc:
                # Never expose API keys, prompt payloads, or full upstream responses
                err_code = "answer_validation_failed" if isinstance(exc, ValueError) else "answer_provider_unavailable"
                provider_error = {
                    "code": err_code,
                    "message": f"External answer provider fallback ({type(exc).__name__})",
                }
                warnings.append("External answer provider failed validation or transport; returned local extractive answer")
                result = self.local_answer_provider.answer(query=query, evidence=evidence, policy=policy)
        else:
            result = self.local_answer_provider.answer(query=query, evidence=evidence, policy=policy)

        next_step: str | None = None
        if result.evidence_status in ("partial", "none"):
            doc_ids = [ch.record_id for ch in evidence if ch.kind == "document"] + pending_doc_ids
            if pending_doc_ids:
                next_step = f"Wait for extraction and call read_document on: {', '.join(pending_doc_ids[:3])}"
            elif doc_ids:
                next_step = f"Inspect full document content with read_document on: {', '.join(doc_ids[:3])}"
            elif related_ids:
                next_step = f"Read full records with read_records on: {', '.join(related_ids[:3])}"
            else:
                next_step = "Try broader keywords with search_memory or catalog_page, or clarify missing information."

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        out: dict[str, Any] = {
            "answer": result.answer,
            "evidence_status": result.evidence_status,
            "citations": result.citations,
            "related_record_ids": related_ids[:5],
            "missing_information": result.missing_information,
            "next_step": next_step,
            "provider": result.provider,
            "model": result.model,
            "truncated": clipped,
            "diagnostics": {
                "candidate_count": len(candidates),
                "evidence_count": len(evidence),
                "evidence_chars": evidence_chars,
                "pending_document_ids": pending_doc_ids,
                "failed_document_ids": failed_doc_ids,
                "elapsed_ms": elapsed_ms,
                "provider_latency_ms": result.provider_metadata.get("provider_latency_ms"),
            },
        }
        if result.usage_metadata:
            out["usage"] = result.usage_metadata
        if provider_error is not None:
            out["provider_error"] = provider_error
        return out

    def read_page(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        record_id = str(payload.get("record_id") or "").strip()
        if not record_id:
            raise MemoryServiceError("validation_failed", "read_page requires 'record_id'")
        max_chars = int(payload.get("max_chars", self.config.max_body_chars))

        # 1. Allowlisted read-only policy documents (R17)
        policy_resp = self._try_read_policy_document(record_id, max_chars=max_chars)
        if policy_resp is not None:
            return policy_resp

        # 2. Authorized raw event read for citation verification (R17)
        if record_id.startswith("evt_"):
            evt = self.index.get_event(record_id)
            if evt is None:
                raise MemoryServiceError("not_found_or_unavailable", "Record not found or unavailable")
            require_scope(evt["scope_id"], ctx["allowed_scopes"], hide_existence=True)
            evt_path = Path(evt["file_path"])
            evt_doc = json.loads(evt_path.read_text(encoding="utf-8")) if evt_path.is_file() else evt
            content = str(evt_doc.get("content") or "")
            return {
                "id": record_id,
                "kind": "event",
                "scope_id": evt["scope_id"],
                "revision": 1,
                "metadata": {k: v for k, v in evt_doc.items() if k != "content"},
                "body": content[:max_chars],
                "truncated": len(content) > max_chars,
                "related": [],
            }

        # 3. Reconcile record file on disk before returning so manual Obsidian edits are visible (R12)
        rec = self.index.reconcile_record_file(record_id)
        if rec is None:
            raise MemoryServiceError("not_found_or_unavailable", "Record not found or unavailable")
        require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        # Filter related records AND sanitize metadata strictly by scope so private IDs never leak (R04)
        raw_rels = self.index.get_relations(record_id)
        permitted_rels: list[dict[str, Any]] = []
        for rel in raw_rels:
            other_id = rel["target_id"] if rel["source_id"] == record_id else rel["source_id"]
            other = self.index.get_record(other_id)
            if other is not None and scope_permitted(other["scope_id"], ctx["allowed_scopes"]):
                permitted_rels.append(
                    {
                        "type": rel["rel_type"],
                        "direction": "outbound" if rel["source_id"] == record_id else "inbound",
                        "record_id": other["id"],
                        "title": other["title"],
                        "scope_id": other["scope_id"],
                    }
                )

        sanitized_meta = self._sanitize_metadata(rec["metadata"], ctx["allowed_scopes"])
        body = rec["body"][:max_chars]
        return {
            "id": rec["id"],
            "kind": rec["kind"],
            "scope_id": rec["scope_id"],
            "revision": rec["revision"],
            "metadata": sanitized_meta,
            "body": body,
            "truncated": len(rec["body"]) > max_chars,
            "related": permitted_rels,
        }

    def _try_read_policy_document(self, record_id: str, *, max_chars: int) -> dict[str, Any] | None:
        """Allow reading versioned policy files strictly within START-HERE.md or System/{Rules,Templates}/ (R17, F02)."""
        if "\\" in record_id or ".." in record_id.split("/") or record_id.startswith("/"):
            return None
        norm = record_id.strip()
        if not norm.endswith(".md"):
            return None

        vault_root = self.config.vault_dir.resolve()
        if norm == "START-HERE.md":
            allowed_root = vault_root
            raw_candidate = vault_root / "START-HERE.md"
        elif norm.startswith("System/Rules/"):
            allowed_root = (vault_root / "System" / "Rules").resolve()
            raw_candidate = vault_root / norm
        elif norm.startswith("System/Templates/"):
            allowed_root = (vault_root / "System" / "Templates").resolve()
            raw_candidate = vault_root / norm
        else:
            return None

        # Reject symlinks and verify canonical containment inside the exact permitted policy subtree
        if raw_candidate.is_symlink():
            return None
        try:
            candidate = ensure_within(allowed_root, raw_candidate)
        except MemoryServiceError:
            return None
        if norm == "START-HERE.md" and candidate != (vault_root / "START-HERE.md").resolve():
            return None
        if not candidate.is_file():
            return None

        raw = candidate.read_text(encoding="utf-8")
        return {
            "id": norm,
            "kind": "policy",
            "scope_id": "shared",
            "revision": 1,
            "metadata": {"path": norm, "policy_version": self.config.policy_version, "read_only": True},
            "body": raw[:max_chars],
            "truncated": len(raw) > max_chars,
            "related": [],
        }

    def _sanitize_metadata(self, meta: dict[str, Any], allowed_scopes: list[str]) -> dict[str, Any]:
        """Strip any restricted relation, source, or dependency IDs from returned metadata (R04)."""
        clean = dict(meta)
        if "relations" in clean and isinstance(clean["relations"], list):
            filtered_rels = []
            for rel in clean["relations"]:
                if not isinstance(rel, dict) or not rel.get("target_id"):
                    continue
                target = self.index.get_record(str(rel["target_id"]))
                if target is not None and scope_permitted(target["scope_id"], allowed_scopes):
                    filtered_rels.append(rel)
            clean["relations"] = filtered_rels

        if "sources" in clean and isinstance(clean["sources"], list):
            clean["sources"] = self._filter_sources_for_scope(clean["sources"], allowed_scopes)

        if "depends_on" in clean and isinstance(clean["depends_on"], list):
            filtered_deps = []
            for dep_id in clean["depends_on"]:
                dep = self.index.get_record(str(dep_id))
                if dep is not None and scope_permitted(dep["scope_id"], allowed_scopes):
                    filtered_deps.append(dep_id)
            clean["depends_on"] = filtered_deps

        return clean

    def _filter_sources_for_scope(self, sources: list[Any], allowed_scopes: list[str]) -> list[Any]:
        out: list[Any] = []
        for s in sources:
            if not isinstance(s, dict) or not s.get("record_id"):
                continue
            sid = str(s["record_id"])
            src_scope = self._resolve_source_scope(sid)
            if src_scope is not None and scope_permitted(src_scope, allowed_scopes):
                out.append(s)
        return out

    # -- Memories -------------------------------------------------------------

    def create_memory(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope_id = normalize_scope_id(str(payload.get("scope_id") or ""))
        require_scope(scope_id, ctx["allowed_scopes"])

        title = str(payload.get("title") or "").strip()
        body = str(payload.get("body") or "").strip()
        if not title or not body:
            raise MemoryServiceError("validation_failed", "create_memory requires non-empty 'title' and 'body'")
        if len(body) > self.config.max_body_chars:
            raise MemoryServiceError("validation_failed", "Memory body exceeds max length")

        origin = str(payload.get("origin") or "")
        status = str(payload.get("status") or ("uncertain" if origin == "inference" else "current"))
        if origin == "inference" and status == "current":
            status = "uncertain"
            warnings.append("Inference origin downgraded status from 'current' to 'uncertain' per memory policy")

        sources = payload.get("sources") or []
        mem_type = str(payload.get("type") or "")
        self._validate_sources(
            sources,
            caller_scopes=ctx["allowed_scopes"],
            target_scope=scope_id,
            origin=origin,
            record_type=mem_type,
            status=status,
        )

        mem_id = new_id("mem")
        now = utc_now_iso()
        meta: dict[str, Any] = {
            "schema_version": "1.0",
            "id": mem_id,
            "type": mem_type,
            "scope_id": scope_id,
            "project_id": payload.get("project_id"),
            "title": title,
            "revision": 1,
            "status": status,
            "origin": origin,
            "recorded_at": now,
            "updated_at": now,
            "occurred_at": payload.get("occurred_at"),
            "valid_from": payload.get("valid_from"),
            "valid_until": payload.get("valid_until"),
            "sources": sources,
            "relations": list(payload.get("relations") or []),
            "processing": payload.get("processing"),
            "archived": False,
        }
        self.schemas.validate("memory", meta)

        full_body = f"# {title}\n\n{body}" if not body.startswith("# ") else body
        rendered = render_markdown(meta, full_body)
        target_path = self._resolve_record_path(
            kind="memory", scope_id=scope_id, record_id=mem_id, title=title, folder=payload.get("folder")
        )
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="create_memory",
            ops=[FileMutationOp(path=target_path, action="write", after_content=rendered)],
            metadata={"record_id": mem_id, "scope_id": scope_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=mem_id,
            kind="memory",
            meta=meta,
            body=full_body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.refresh_derived_views()
        self.journal.mark_completed(entry["mutation_id"])
        return {"record_id": mem_id, "revision": 1, "mutation_id": entry["mutation_id"], "status": status}

    def update_memory(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record_id = str(payload.get("record_id") or "").strip()
        expected_rev = payload.get("expected_revision")
        changes = payload.get("changes")
        reason = str(payload.get("reason") or "").strip()
        source_ids = payload.get("source_ids") or []

        if not record_id or not isinstance(expected_rev, int) or not isinstance(changes, dict) or not changes:
            raise MemoryServiceError(
                "validation_failed",
                "update_memory requires 'record_id', integer 'expected_revision', and non-empty 'changes'",
            )
        if not reason:
            raise MemoryServiceError("validation_failed", "update_memory requires a non-empty 'reason'")

        unknown_fields = set(changes.keys()) - MEMORY_UPDATE_ALLOWLIST
        if unknown_fields:
            raise MemoryServiceError(
                "validation_failed",
                f"Disallowed fields in update_memory: {sorted(unknown_fields)}",
            )

        rec = self.index.get_record(record_id)
        if rec is None or rec["kind"] != "memory":
            raise MemoryServiceError("not_found_or_unavailable", "Record not found or unavailable")
        require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        if rec["revision"] != expected_rev:
            raise MemoryServiceError(
                "revision_conflict",
                f"Expected revision {expected_rev}, but current revision is {rec['revision']}",
                details={"current_revision": rec["revision"]},
            )

        meta = dict(rec["metadata"])

        # Enforce epistemic inference discipline on updates too (R07)
        if meta.get("origin") == "inference" and changes.get("status") == "current":
            raise MemoryServiceError(
                "validation_failed",
                "An inference cannot be promoted to 'current' via status update; create a sourced explicit record or supersede it",
            )

        body = rec["body"]
        for key, val in changes.items():
            if key == "body":
                body = str(val)
            else:
                meta[key] = val

        if "sources" in changes:
            self._validate_sources(meta["sources"], caller_scopes=ctx["allowed_scopes"], target_scope=rec["scope_id"])

        if source_ids:
            new_source_objs = [{"record_id": str(sid)} for sid in source_ids]
            self._validate_sources(new_source_objs, caller_scopes=ctx["allowed_scopes"], target_scope=rec["scope_id"])
            existing_sources = list(meta.get("sources") or [])
            seen_ids = {s.get("record_id") for s in existing_sources}
            for obj in new_source_objs:
                if obj["record_id"] not in seen_ids:
                    existing_sources.append(obj)
                    seen_ids.add(obj["record_id"])
            meta["sources"] = existing_sources

        meta["revision"] = rec["revision"] + 1
        meta["updated_at"] = utc_now_iso()
        self.schemas.validate("memory", meta)

        target_path = Path(rec["file_path"])
        # Save durable historical revision before overwriting (R11)
        self._save_prior_revision(rec, target_path, actor=client.client_id, reason=reason)

        rendered = render_markdown(meta, body)
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="update_memory",
            ops=[
                FileMutationOp(
                    path=target_path,
                    action="write",
                    after_content=rendered,
                    expected_before_hash=rec["content_hash"],
                )
            ],
            metadata={"record_id": record_id, "reason": reason},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=record_id,
            kind="memory",
            meta=meta,
            body=body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.refresh_derived_views()
        self.journal.mark_completed(entry["mutation_id"])
        return {"record_id": record_id, "revision": meta["revision"], "mutation_id": entry["mutation_id"]}

    # -- Tasks ----------------------------------------------------------------

    def create_task(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope_id = normalize_scope_id(str(payload.get("scope_id") or ""))
        require_scope(scope_id, ctx["allowed_scopes"])

        title = str(payload.get("title") or "").strip()
        if not title:
            raise MemoryServiceError("validation_failed", "create_task requires a non-empty 'title'")

        origin = str(payload.get("origin") or "explicit_user_statement")
        is_proposal = bool(payload.get("proposal", False)) or origin == "assistant_proposal"
        status = "inbox" if is_proposal else str(payload.get("status") or "inbox")
        if is_proposal and payload.get("status") and payload.get("status") != "inbox":
            warnings.append("Assistant-suggested tasks must enter 'inbox' as proposals")

        priority = str(payload.get("priority") or "normal")
        sources = payload.get("sources") or []
        self._validate_sources(
            sources,
            caller_scopes=ctx["allowed_scopes"],
            target_scope=scope_id,
            origin=origin,
            record_type="task",
            status=status,
        )

        task_id = new_id("task")
        depends_on = list(payload.get("depends_on") or [])
        if depends_on:
            all_dep_map = {
                t["id"]: list(t["metadata"].get("depends_on") or [])
                for t in self.index.list_records(kind="task", include_archived=True)
            }
            check_dependency_cycles(task_id, depends_on, all_dep_map)

        now = utc_now_iso()
        meta: dict[str, Any] = {
            "schema_version": "1.0",
            "id": task_id,
            "type": "task",
            "scope_id": scope_id,
            "project_id": payload.get("project_id"),
            "title": title,
            "revision": 1,
            "status": status,
            "priority": priority,
            "origin": origin,
            "proposal": is_proposal,
            "scheduled_date": payload.get("scheduled_date"),
            "due_date": payload.get("due_date"),
            "blocked_reason": payload.get("blocked_reason"),
            "depends_on": depends_on,
            "completed_at": None,
            "completion_history": [],
            "recorded_at": now,
            "updated_at": now,
            "sources": sources,
            "relations": list(payload.get("relations") or []),
            "archived": False,
        }
        self.schemas.validate("task", meta)

        body = str(payload.get("body") or f"# {title}\n\n## Notes\nNo deadline has been stated.")
        if not body.startswith("# "):
            body = f"# {title}\n\n{body}"

        rendered = render_markdown(meta, body)
        target_path = self._resolve_record_path(
            kind="task", scope_id=scope_id, record_id=task_id, title=title, folder=payload.get("folder")
        )
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="create_task",
            ops=[FileMutationOp(path=target_path, action="write", after_content=rendered)],
            metadata={"record_id": task_id, "scope_id": scope_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=task_id,
            kind="task",
            meta=meta,
            body=body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.refresh_derived_views()
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "record_id": task_id,
            "revision": 1,
            "status": status,
            "proposal": is_proposal,
            "mutation_id": entry["mutation_id"],
        }

    def update_task(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record_id = str(payload.get("record_id") or "").strip()
        expected_rev = payload.get("expected_revision")
        changes = payload.get("changes")
        source_ids = payload.get("source_ids") or []
        reason = payload.get("reason")
        explicit_user_instruction = bool(payload.get("explicit_user_instruction", False))

        if not record_id or not isinstance(expected_rev, int) or not isinstance(changes, dict) or not changes:
            raise MemoryServiceError(
                "validation_failed",
                "update_task requires 'record_id', integer 'expected_revision', and non-empty 'changes'",
            )
        unknown_fields = set(changes.keys()) - TASK_UPDATE_ALLOWLIST
        if unknown_fields:
            raise MemoryServiceError(
                "validation_failed",
                f"Disallowed fields in update_task: {sorted(unknown_fields)}",
            )

        rec = self.index.get_record(record_id)
        if rec is None or rec["kind"] != "task":
            raise MemoryServiceError("not_found_or_unavailable", "Task not found or unavailable")
        require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        if rec["revision"] != expected_rev:
            raise MemoryServiceError(
                "revision_conflict",
                f"Expected revision {expected_rev}, but current revision is {rec['revision']}",
                details={"current_revision": rec["revision"]},
            )

        meta = dict(rec["metadata"])
        body = rec["body"]
        old_status = meta["status"]

        for key, val in changes.items():
            if key == "body":
                body = str(val)
            else:
                meta[key] = val

        if "sources" in changes:
            self._validate_sources(meta["sources"], caller_scopes=ctx["allowed_scopes"], target_scope=rec["scope_id"])

        new_status = meta["status"]
        new_deps = list(meta.get("depends_on") or [])

        all_tasks = self.index.list_records(kind="task", include_archived=True)
        dep_map = {t["id"]: list(t["metadata"].get("depends_on") or []) for t in all_tasks}
        check_dependency_cycles(record_id, new_deps, dep_map)
        unresolved = {
            t["id"] for t in all_tasks if t["metadata"].get("status") not in ("done", "cancelled")
        }

        validate_task_transition(
            current_status=old_status,
            new_status=new_status,
            blocked_reason=meta.get("blocked_reason"),
            depends_on=new_deps,
            unresolved_dep_ids=unresolved,
            has_completion_evidence=bool(source_ids) or explicit_user_instruction,
            reopen_reason=str(reason) if reason else None,
        )

        now = utc_now_iso()
        history = list(meta.get("completion_history") or [])
        if new_status == "done" and old_status != "done":
            meta["completed_at"] = now
            history.append({"action": "completed", "at": now, "reason": str(reason) if reason else None})
        elif new_status == "cancelled" and old_status != "cancelled":
            history.append({"action": "cancelled", "at": now, "reason": str(reason) if reason else None})
        elif old_status in ("done", "cancelled") and new_status == "next":
            meta["completed_at"] = None
            history.append({"action": "reopened", "at": now, "reason": str(reason)})
        meta["completion_history"] = history

        if source_ids:
            new_source_objs = [{"record_id": str(sid)} for sid in source_ids]
            self._validate_sources(new_source_objs, caller_scopes=ctx["allowed_scopes"], target_scope=rec["scope_id"])
            existing_sources = list(meta.get("sources") or [])
            seen = {s.get("record_id") for s in existing_sources}
            for obj in new_source_objs:
                if obj["record_id"] not in seen:
                    existing_sources.append(obj)
                    seen.add(obj["record_id"])
            meta["sources"] = existing_sources

        meta["revision"] = rec["revision"] + 1
        meta["updated_at"] = now
        self.schemas.validate("task", meta)

        target_path = Path(rec["file_path"])
        self._save_prior_revision(rec, target_path, actor=client.client_id, reason=str(reason or "Task updated"))

        rendered = render_markdown(meta, body)
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="update_task",
            ops=[
                FileMutationOp(
                    path=target_path,
                    action="write",
                    after_content=rendered,
                    expected_before_hash=rec["content_hash"],
                )
            ],
            metadata={"record_id": record_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=record_id,
            kind="task",
            meta=meta,
            body=body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.refresh_derived_views()
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "record_id": record_id,
            "revision": meta["revision"],
            "status": new_status,
            "mutation_id": entry["mutation_id"],
        }

    # -- Document Ingestion ---------------------------------------------------

    def ingest_document(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        scope_id = normalize_scope_id(str(payload.get("scope_id") or ""))
        require_scope(scope_id, ctx["allowed_scopes"])

        original_filename = Path(str(payload.get("original_filename") or "")).name
        media_type = str(payload.get("media_type") or "application/octet-stream").strip()
        content_b64 = payload.get("content_base64")
        if not original_filename or not isinstance(content_b64, str):
            raise MemoryServiceError(
                "validation_failed",
                "ingest_document requires 'original_filename' and 'content_base64'",
            )
        try:
            raw_bytes = base64.b64decode(content_b64, validate=True)
        except Exception as exc:
            raise MemoryServiceError("validation_failed", f"Invalid base64 payload: {exc}") from exc

        if len(raw_bytes) > self.config.max_attachment_bytes:
            raise MemoryServiceError(
                "validation_failed",
                f"Attachment exceeds max size ({self.config.max_attachment_bytes} bytes)",
            )

        checksum = sha256_bytes(raw_bytes)
        doc_id = new_id("doc")
        now = utc_now_iso()
        safe_ext = "".join(ch for ch in Path(original_filename).suffix if ch.isalnum() or ch == ".")[:12]
        att_rel = Path(scope_id.replace("/", "_")) / f"{doc_id}{safe_ext}"
        att_path = ensure_within(self.config.attachments_dir, self.config.attachments_dir / att_rel)
        atomic_write_bytes(att_path, raw_bytes)

        title = str(payload.get("title") or Path(original_filename).stem or doc_id)
        meta: dict[str, Any] = {
            "schema_version": "1.0",
            "id": doc_id,
            "type": "document",
            "scope_id": scope_id,
            "project_id": payload.get("project_id"),
            "title": title,
            "revision": 1,
            "content_version": 1,
            "write_version": 1,
            "original_attachment_path": str(att_path.relative_to(self.config.records_dir)),
            "original_filename": original_filename,
            "media_type": media_type,
            "checksum_sha256": checksum,
            "size_bytes": len(raw_bytes),
            "acquisition_source": payload.get("acquisition_source"),
            "acquired_at": now,
            "extraction_status": "pending",
            "page_count": None,
            "derived_note_ids": [],
            "archived": False,
        }
        self.schemas.validate("document", meta)

        body = (
            f"# {title}\n\n"
            f"## Metadata\n"
            f"- Original filename: `{original_filename}`\n"
            f"- Media type: `{media_type}`\n"
            f"- Checksum (SHA-256): `{checksum}`\n"
            f"- Extraction status: `pending`\n"
        )
        rendered = render_markdown(meta, body)
        companion_path = self._resolve_record_path(
            kind="document", scope_id=scope_id, record_id=doc_id, title=title, folder=payload.get("folder")
        )
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="ingest_document",
            ops=[FileMutationOp(path=companion_path, action="write", after_content=rendered)],
            metadata={"record_id": doc_id, "document_id": doc_id, "scope_id": scope_id},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=doc_id,
            kind="document",
            meta=meta,
            body=body,
            file_path=companion_path,
            raw_hash=content_hash(rendered),
        )
        job = self.index.enqueue_job(
            job_id=new_id("job"),
            job_type="extract_document",
            payload={"document_id": doc_id, "scope_id": scope_id, "media_type": media_type},
        )
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "document_id": doc_id,
            "checksum_sha256": checksum,
            "extraction_status": "pending",
            "extraction_job_id": job["job_id"],
            "mutation_id": entry["mutation_id"],
        }

    def read_document(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
    ) -> dict[str, Any]:
        """Bounded, cursor-paginated read of extracted document text from cache (WP2)."""
        raw_doc_id = payload.get("document_id")
        if not isinstance(raw_doc_id, str) or not raw_doc_id.strip():
            raise MemoryServiceError("validation_failed", "read_document requires a non-empty 'document_id'")
        doc_id = raw_doc_id.strip()
        if "/" in doc_id or "\\" in doc_id or ".." in doc_id or "\x00" in doc_id:
            raise MemoryServiceError("validation_failed", "read_document accepts a document_id, never a filesystem path")

        raw_page = payload.get("page")
        raw_cursor = payload.get("cursor")
        if raw_page is not None and raw_cursor is not None:
            raise MemoryServiceError("validation_failed", "'page' and 'cursor' are mutually exclusive")

        raw_max_chars = payload.get("max_chars", DEFAULT_READ_DOC_MAX_CHARS)
        if not isinstance(raw_max_chars, int) or isinstance(raw_max_chars, bool) or raw_max_chars < 1:
            raise MemoryServiceError("validation_failed", "'max_chars' must be a positive integer")
        max_chars = min(raw_max_chars, MAX_READ_DOC_MAX_CHARS)

        if self.sync_v2.journal.is_document_fenced(doc_id):
            raise MemoryServiceError(
                "repair_required",
                "Document has an unresolved sync v2 mutation fence and requires repair before reading",
            )
        rec = self.index.reconcile_record_file(doc_id)
        if rec is None:
            raise MemoryServiceError("not_found_or_unavailable", "Document not found or unavailable")
        require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)
        if rec["kind"] != "document":
            raise MemoryServiceError("validation_failed", "read_document only supports document records")

        meta = rec["metadata"]
        ext_status = str(meta.get("extraction_status") or "pending")
        rev = int(rec["revision"])

        if ext_status == "pending":
            raise MemoryServiceError(
                "document_processing",
                "Document extraction is pending; retry after background extraction completes",
                retryable=True,
                details={
                    "document_id": doc_id,
                    "extraction_status": "pending",
                    "revision": rev,
                    "retry_hint": "Retry read_document once extraction finishes.",
                },
            )
        if ext_status in ("failed", "skipped"):
            raise MemoryServiceError(
                "document_extraction_failed",
                f"Document extraction status is '{ext_status}'; use read_page for metadata only",
                details={
                    "document_id": doc_id,
                    "extraction_status": ext_status,
                    "revision": rev,
                    "fallback": "read_page",
                },
            )

        scope_hash = compute_scope_hash(ctx["allowed_scopes"])
        filter_hash = compute_filter_hash({"op": "read_document", "document_id": doc_id, "revision": rev})
        page_num = 1
        offset = 0

        if raw_cursor is not None:
            if not isinstance(raw_cursor, str) or not raw_cursor.strip():
                raise MemoryServiceError("document_cursor_invalid", "cursor must be a non-empty string")
            cur_row = self.index.get_cursor(raw_cursor.strip())
            if cur_row is None:
                raise MemoryServiceError("document_cursor_invalid", "Document cursor is invalid or expired")
            cur_payload = cur_row["payload"]
            if (
                int(cur_row["version"]) != CATALOG_VERSION
                or cur_row["context_id"] != ctx["context_id"]
                or cur_row["client_id"] != client.client_id
                or cur_row["scope_hash"] != scope_hash
                or cur_row["filter_hash"] != filter_hash
                or cur_row["expires_at"] <= utc_now_iso()
                or cur_payload.get("mode") != "document"
                or cur_payload.get("document_id") != doc_id
                or int(cur_payload.get("revision", -1)) != rev
            ):
                raise MemoryServiceError(
                    "document_cursor_invalid",
                    "Document cursor is expired, mismatched, or stale for the current document revision",
                )
            page_num = int(cur_payload.get("page", 1))
            offset = int(cur_payload.get("offset", 0))
        elif raw_page is not None:
            if not isinstance(raw_page, int) or isinstance(raw_page, bool) or raw_page < 1:
                raise MemoryServiceError("validation_failed", "'page' must be a 1-based integer >= 1")
            page_num = raw_page

        cache = read_extraction_cache(
            self.config,
            doc_id,
            content_version=int(meta.get("content_version") or 1),
            checksum_sha256=str(meta.get("checksum_sha256") or "") or None,
        )
        if cache is None:
            raise MemoryServiceError(
                "document_extraction_failed",
                "Extracted document cache is unavailable; use read_page for metadata or re-sync",
                details={"document_id": doc_id, "extraction_status": ext_status, "revision": rev},
            )
        pages = cache.get("pages") or []
        page_count = int(cache.get("page_count") or len(pages) or 0)
        if not pages:
            return {
                "document_id": doc_id,
                "title": rec["title"],
                "scope_id": rec["scope_id"],
                "revision": rev,
                "checksum_sha256": meta.get("checksum_sha256"),
                "extraction_status": ext_status,
                "page": 1,
                "page_count": page_count,
                "offset": 0,
                "text": "",
                "truncated": False,
                "has_more": False,
                "next_cursor": None,
            }

        target_page: dict[str, Any] | None = None
        for p in pages:
            if int(p.get("page", 0)) == page_num:
                target_page = p
                break
        if target_page is None and 1 <= page_num <= len(pages):
            target_page = pages[page_num - 1]
        if target_page is None:
            raise MemoryServiceError(
                "validation_failed",
                f"Page {page_num} out of range (available pages: {len(pages)})",
            )

        full_text = str(target_page.get("text") or "")
        text_slice, next_offset, page_truncated = slice_text_bounded(
            full_text, offset=offset, max_chars=max_chars
        )

        next_cursor: str | None = None
        has_next_page = page_num < len(pages)
        has_more = page_truncated or has_next_page

        if page_truncated:
            next_page_num, next_page_offset = page_num, next_offset
        elif has_next_page:
            next_page_num, next_page_offset = page_num + 1, 0
        else:
            next_page_num, next_page_offset = page_num, next_offset

        if has_more:
            cursor_id = new_id("dcur")
            self.index.save_cursor(
                cursor_id=cursor_id,
                version=CATALOG_VERSION,
                context_id=ctx["context_id"],
                client_id=client.client_id,
                scope_hash=scope_hash,
                project_id=rec.get("project_id"),
                filter_hash=filter_hash,
                payload={
                    "mode": "document",
                    "document_id": doc_id,
                    "revision": rev,
                    "page": next_page_num,
                    "offset": next_page_offset,
                },
                issued_at=utc_now_iso(),
                expires_at=ctx["expires_at"],
            )
            next_cursor = cursor_id

        return {
            "document_id": doc_id,
            "title": rec["title"],
            "scope_id": rec["scope_id"],
            "revision": rev,
            "checksum_sha256": meta.get("checksum_sha256"),
            "extraction_status": ext_status,
            "page": page_num,
            "page_count": max(page_count, len(pages)),
            "offset": offset,
            "text": text_slice,
            "truncated": page_truncated,
            "has_more": has_more,
            "next_cursor": next_cursor,
        }

    def sync_document(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Idempotent, source_key-addressed document upsert for portable local-to-MCP sync (WP5)."""
        scope_id = normalize_scope_id(str(payload.get("scope_id") or ""))
        require_scope(scope_id, ctx["allowed_scopes"])

        source_key = normalize_source_key(payload.get("source_key"))
        original_filename = Path(str(payload.get("original_filename") or Path(source_key).name)).name
        media_type = str(payload.get("media_type") or "text/markdown").strip()
        content_b64 = payload.get("content_base64")
        if not original_filename or not isinstance(content_b64, str):
            raise MemoryServiceError(
                "validation_failed",
                "sync_document requires 'source_key', 'original_filename', and 'content_base64'",
            )

        mode = str(payload.get("mode") or "create_or_update").strip()
        if mode not in ("create_or_update", "if_match_revision"):
            raise MemoryServiceError("validation_failed", "'mode' must be 'create_or_update' or 'if_match_revision'")
        if_match_rev = payload.get("if_match_revision")
        if if_match_rev is not None and (not isinstance(if_match_rev, int) or isinstance(if_match_rev, bool) or if_match_rev < 1):
            raise MemoryServiceError("validation_failed", "'if_match_revision' must be a positive integer")
        if mode == "if_match_revision" and if_match_rev is None:
            raise MemoryServiceError("validation_failed", "mode='if_match_revision' requires 'if_match_revision'")

        try:
            raw_bytes = base64.b64decode(content_b64, validate=True)
        except Exception as exc:
            raise MemoryServiceError("validation_failed", f"Invalid base64 payload: {exc}") from exc

        if len(raw_bytes) > self.config.max_attachment_bytes:
            raise MemoryServiceError(
                "validation_failed",
                f"Attachment exceeds max size ({self.config.max_attachment_bytes} bytes)",
            )

        actual_sha = sha256_bytes(raw_bytes)
        declared_sha = payload.get("sha256")
        if declared_sha is not None:
            if not isinstance(declared_sha, str) or declared_sha.strip().lower() != actual_sha:
                raise MemoryServiceError(
                    "document_hash_mismatch",
                    "Provided sha256 does not match decoded content_base64 bytes",
                    details={"expected_sha256": str(declared_sha), "actual_sha256": actual_sha},
                )

        existing = self.index.find_document_by_source_key(scope_id, source_key)

        if existing is not None:
            cur_rev = int(existing["revision"])
            cur_sha = str(existing["metadata"].get("checksum_sha256") or "")
            if if_match_rev is not None and cur_rev != if_match_rev:
                raise MemoryServiceError(
                    "document_revision_conflict",
                    f"Expected document revision {if_match_rev}, but current revision is {cur_rev}",
                    details={
                        "document_id": existing["id"],
                        "source_key": source_key,
                        "current_revision": cur_rev,
                        "current_sha256": cur_sha,
                    },
                )
            if cur_sha == actual_sha:
                return {
                    "document_id": existing["id"],
                    "source_key": source_key,
                    "scope_id": scope_id,
                    "revision": cur_rev,
                    "checksum_sha256": actual_sha,
                    "action": "unchanged",
                    "extraction_status": existing["metadata"].get("extraction_status", "pending"),
                }

            # Content changed: preserve revision snapshot + historical attachment, replace attachment, invalidate cache
            doc_id = existing["id"]
            target_path = Path(existing["file_path"])
            self._save_prior_revision(existing, target_path, actor=client.client_id, reason=f"sync_document update ({source_key})")
            archive_attachment_revision(
                self.config,
                doc_id=doc_id,
                revision=cur_rev,
                original_attachment_path=existing["metadata"].get("original_attachment_path"),
            )

            att_rel = Path(str(existing["metadata"]["original_attachment_path"]))
            att_path = ensure_within(self.config.records_dir, self.config.records_dir / att_rel)
            atomic_write_bytes(att_path, raw_bytes)
            invalidate_extraction_cache(self.config, doc_id)

            now = utc_now_iso()
            meta = dict(existing["metadata"])
            new_rev = cur_rev + 1
            title = str(payload.get("title") or meta.get("title") or Path(original_filename).stem or doc_id)
            meta["title"] = title
            meta["original_filename"] = original_filename
            meta["media_type"] = media_type
            meta["checksum_sha256"] = actual_sha
            meta["size_bytes"] = len(raw_bytes)
            meta["source_key"] = source_key
            meta["revision"] = new_rev
            meta["content_version"] = int(meta.get("content_version") or 1) + 1
            meta["write_version"] = int(meta.get("write_version") or 1) + 1
            meta["updated_at"] = now
            meta["extraction_status"] = "pending"
            meta["page_count"] = None
            if payload.get("project_id") is not None:
                meta["project_id"] = payload.get("project_id")
            self.schemas.validate("document", meta)

            body = (
                f"# {title}\n\n"
                f"## Metadata\n"
                f"- Source key: `{source_key}`\n"
                f"- Original filename: `{original_filename}`\n"
                f"- Media type: `{media_type}`\n"
                f"- Checksum (SHA-256): `{actual_sha}`\n"
                f"- Extraction status: `pending`\n"
            )
            rendered = render_markdown(meta, body)
            idem = idempotency_meta or {}
            entry = self.journal.execute(
                operation="sync_document",
                ops=[
                    FileMutationOp(
                        path=target_path,
                        action="write",
                        after_content=rendered,
                        expected_before_hash=existing["content_hash"],
                    )
                ],
                metadata={"record_id": doc_id, "document_id": doc_id, "scope_id": scope_id, "source_key": source_key},
                client_id=idem.get("client_id"),
                idempotency_key=idem.get("idempotency_key"),
                request_hash=idem.get("request_hash"),
            )
            self.journal.mark_projecting(entry["mutation_id"])
            self.index.upsert_record(
                record_id=doc_id,
                kind="document",
                meta=meta,
                body=body,
                file_path=target_path,
                raw_hash=content_hash(rendered),
            )
            job = self.index.enqueue_job(
                job_id=new_id("job"),
                job_type="extract_document",
                payload={
                    "document_id": doc_id,
                    "scope_id": scope_id,
                    "media_type": media_type,
                    "content_version": meta["content_version"],
                    "checksum_sha256": actual_sha,
                },
            )
            self.journal.mark_completed(entry["mutation_id"])
            return {
                "document_id": doc_id,
                "source_key": source_key,
                "scope_id": scope_id,
                "revision": new_rev,
                "checksum_sha256": actual_sha,
                "action": "updated",
                "extraction_status": "pending",
                "extraction_job_id": job["job_id"],
                "mutation_id": entry["mutation_id"],
            }

        # No existing document for (scope_id, source_key)
        if if_match_rev is not None:
            raise MemoryServiceError(
                "document_revision_conflict",
                f"Expected document revision {if_match_rev}, but no document exists for source_key '{source_key}'",
                details={"source_key": source_key, "current_revision": None},
            )

        doc_id = new_id("doc")
        now = utc_now_iso()
        safe_ext = "".join(ch for ch in Path(original_filename).suffix if ch.isalnum() or ch == ".")[:12]
        att_rel = Path(scope_id.replace("/", "_")) / f"{doc_id}{safe_ext}"
        att_path = ensure_within(self.config.attachments_dir, self.config.attachments_dir / att_rel)
        atomic_write_bytes(att_path, raw_bytes)

        title = str(payload.get("title") or Path(original_filename).stem or doc_id)
        meta = {
            "schema_version": "1.0",
            "id": doc_id,
            "type": "document",
            "scope_id": scope_id,
            "project_id": payload.get("project_id"),
            "title": title,
            "revision": 1,
            "content_version": 1,
            "write_version": 1,
            "original_attachment_path": str(att_path.relative_to(self.config.records_dir)),
            "original_filename": original_filename,
            "media_type": media_type,
            "checksum_sha256": actual_sha,
            "size_bytes": len(raw_bytes),
            "acquisition_source": payload.get("acquisition_source") or "sync_document",
            "source_key": source_key,
            "acquired_at": now,
            "updated_at": now,
            "extraction_status": "pending",
            "page_count": None,
            "derived_note_ids": [],
            "archived": False,
        }
        self.schemas.validate("document", meta)

        body = (
            f"# {title}\n\n"
            f"## Metadata\n"
            f"- Source key: `{source_key}`\n"
            f"- Original filename: `{original_filename}`\n"
            f"- Media type: `{media_type}`\n"
            f"- Checksum (SHA-256): `{actual_sha}`\n"
            f"- Extraction status: `pending`\n"
        )
        rendered = render_markdown(meta, body)
        companion_path = self._resolve_record_path(
            kind="document", scope_id=scope_id, record_id=doc_id, title=title, folder=payload.get("folder")
        )
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="sync_document",
            ops=[FileMutationOp(path=companion_path, action="write", after_content=rendered)],
            metadata={"record_id": doc_id, "document_id": doc_id, "scope_id": scope_id, "source_key": source_key},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=doc_id,
            kind="document",
            meta=meta,
            body=body,
            file_path=companion_path,
            raw_hash=content_hash(rendered),
        )
        job = self.index.enqueue_job(
            job_id=new_id("job"),
            job_type="extract_document",
            payload={"document_id": doc_id, "scope_id": scope_id, "media_type": media_type},
        )
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "document_id": doc_id,
            "source_key": source_key,
            "scope_id": scope_id,
            "revision": 1,
            "checksum_sha256": actual_sha,
            "action": "created",
            "extraction_status": "pending",
            "extraction_job_id": job["job_id"],
            "mutation_id": entry["mutation_id"],
        }

    # -- Archive & Forget -----------------------------------------------------

    def archive_record(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record_id = str(payload.get("record_id") or "").strip()
        expected_rev = payload.get("expected_revision")
        reason = str(payload.get("reason") or "").strip()
        if not record_id or not isinstance(expected_rev, int) or not reason:
            raise MemoryServiceError(
                "validation_failed",
                "archive_record requires 'record_id', integer 'expected_revision', and 'reason'",
            )

        rec = self.index.get_record(record_id)
        if rec is None:
            raise MemoryServiceError("not_found_or_unavailable", "Record not found or unavailable")
        require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)

        if rec["revision"] != expected_rev:
            raise MemoryServiceError(
                "revision_conflict",
                f"Expected revision {expected_rev}, but current revision is {rec['revision']}",
                details={"current_revision": rec["revision"]},
            )

        target_path = Path(rec["file_path"])
        self._save_prior_revision(rec, target_path, actor=client.client_id, reason=f"Archived: {reason}")

        meta = dict(rec["metadata"])
        meta["archived"] = True
        meta["archived_at"] = utc_now_iso()
        meta["archived_reason"] = reason
        meta["revision"] = rec["revision"] + 1
        if rec["kind"] == "document":
            meta["write_version"] = int(meta.get("write_version") or rec.get("write_version") or 1) + 1
        meta["updated_at"] = utc_now_iso()

        rendered = render_markdown(meta, rec["body"])
        idem = idempotency_meta or {}
        entry = self.journal.execute(
            operation="archive_record",
            ops=[
                FileMutationOp(
                    path=target_path,
                    action="write",
                    after_content=rendered,
                    expected_before_hash=rec["content_hash"],
                )
            ],
            metadata={"record_id": record_id, "reason": reason},
            client_id=idem.get("client_id"),
            idempotency_key=idem.get("idempotency_key"),
            request_hash=idem.get("request_hash"),
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=record_id,
            kind=rec["kind"],
            meta=meta,
            body=rec["body"],
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.refresh_derived_views()
        self.journal.mark_completed(entry["mutation_id"])
        return {
            "record_id": record_id,
            "archived": True,
            "revision": meta["revision"],
            "mutation_id": entry["mutation_id"],
        }

    def forget_record(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not client.can_forget:
            raise MemoryServiceError("authentication_required", "Client credential is not permitted to forget records")
        record_id = str(payload.get("record_id") or "").strip()
        expected_rev = payload.get("expected_revision")
        reason = str(payload.get("reason") or "").strip()
        confirm = payload.get("confirm_forget") is True
        if not record_id or not reason or not confirm:
            raise MemoryServiceError(
                "validation_failed",
                "forget_record requires 'record_id', 'reason', and explicit 'confirm_forget': true",
            )

        idem = idempotency_meta or {}
        rec = self.index.get_record(record_id)
        if rec is not None:
            require_scope(rec["scope_id"], ctx["allowed_scopes"], hide_existence=True)
            if not isinstance(expected_rev, int) or rec["revision"] != expected_rev:
                raise MemoryServiceError(
                    "revision_conflict",
                    f"Expected revision {expected_rev}, but current revision is {rec['revision']}",
                    details={"current_revision": rec["revision"]},
                )
            ops = [
                FileMutationOp(
                    path=Path(rec["file_path"]),
                    action="delete",
                    expected_before_hash=rec["content_hash"],
                )
            ]
            entry = self.journal.execute(
                operation="forget_record",
                ops=ops,
                metadata={"record_id": record_id},
                client_id=idem.get("client_id"),
                idempotency_key=idem.get("idempotency_key"),
                request_hash=idem.get("request_hash"),
            )
            self.journal.mark_projecting(entry["mutation_id"])

            # Delete document original binary, versioned attachments, v2 journal payloads, and extraction cache (R14, T18)
            artifacts_removed: dict[str, bool] = {}
            if rec["kind"] == "document":
                artifacts_removed = delete_document_artifacts(
                    self.config,
                    doc_id=record_id,
                    original_attachment_path=rec["metadata"].get("original_attachment_path"),
                )
                att_dir = self.config.attachments_dir
                if att_dir.is_dir():
                    for p in att_dir.rglob(f"{record_id}--v*"):
                        if p.is_file():
                            try:
                                p.unlink()
                                artifacts_removed["removed_original"] = True
                            except OSError:
                                pass
                self.sync_v2.journal.purge_for_forget(record_id)

            self.index.delete_jobs_for_target(record_id)
            self.journal.delete_revision_history(record_id)
            self.index.delete_record(record_id)
            self.index.add_tombstone(
                record_id=record_id,
                kind=rec["kind"],
                scope_id=rec["scope_id"],
                fingerprints=[f"id:{record_id}"],
                reason=reason,
            )

            # Cascade cleanup to derived active records citing this record (R13)
            derived_forgotten = self._cascade_forget_derived(record_id, reason=f"Source {record_id} forgotten: {reason}")
            self.refresh_derived_views()
            self.journal.mark_completed(entry["mutation_id"])
            return {
                "record_id": record_id,
                "forgotten": True,
                "tombstone_recorded": True,
                "derived_forgotten_ids": derived_forgotten,
                "artifacts_removed": artifacts_removed,
                "mutation_id": entry["mutation_id"],
                "derived_cleanup": "active indexes, FTS5, revision history, derived records, and views cleaned",
                "limitations": (
                    "Offline backups and any external provider logs previously sent are not retroactively "
                    "erased by this local deletion."
                ),
            }

        evt = self.index.get_event(record_id)
        if evt is not None:
            require_scope(evt["scope_id"], ctx["allowed_scopes"], hide_existence=True)
            evt_path = Path(evt["file_path"])
            if evt_path.exists():
                evt_path.unlink()
            fingerprints = [f"id:{record_id}"]
            if evt.get("source_event_id"):
                fingerprints.append(f"src:{evt['client_id']}:{evt['source_event_id']}")
            self.index.delete_event_index(record_id)
            self.index.add_tombstone(
                record_id=record_id,
                kind="event",
                scope_id=evt["scope_id"],
                fingerprints=fingerprints,
                reason=reason,
            )
            # Cascade cleanup to derived active records citing this event (R13)
            derived_forgotten = self._cascade_forget_derived(record_id, reason=f"Source {record_id} forgotten: {reason}")
            self.refresh_derived_views()
            return {
                "record_id": record_id,
                "forgotten": True,
                "tombstone_recorded": True,
                "derived_forgotten_ids": derived_forgotten,
                "derived_cleanup": "event file, index entry, and derived records without independent sources removed",
                "limitations": (
                    "Offline backups and any external provider logs previously sent are not retroactively "
                    "erased by this local deletion."
                ),
            }

        raise MemoryServiceError("not_found_or_unavailable", "Record not found or unavailable")

    def _cascade_forget_derived(self, forgotten_source_id: str, *, reason: str) -> list[str]:
        """
        Conservatively remove all derived records citing any forgotten source — including
        mixed-source records, their historical revisions, jobs, and downstream derivatives —
        so forgotten private markers cannot survive in blended bodies or history (R13, F06).
        Independent surviving source events remain intact for fresh reconstruction.
        """
        forgotten_ids: list[str] = []
        queue = [forgotten_source_id]
        visited: set[str] = {forgotten_source_id}

        while queue:
            src_id = queue.pop(0)
            dependents = self.index.list_records_citing(src_id)
            for dep in dependents:
                dep_id = dep["id"]
                if dep_id in visited:
                    continue
                dep_path = Path(dep["file_path"])
                if dep_path.is_file():
                    dep_path.unlink()
                if dep["kind"] == "document":
                    delete_document_artifacts(
                        self.config,
                        doc_id=dep_id,
                        original_attachment_path=dep["metadata"].get("original_attachment_path"),
                    )
                self.journal.delete_revision_history(dep_id)
                self.index.delete_jobs_for_target(dep_id)
                self.index.delete_record(dep_id)
                self.index.add_tombstone(
                    record_id=dep_id,
                    kind=dep["kind"],
                    scope_id=dep["scope_id"],
                    fingerprints=[f"id:{dep_id}"],
                    reason=reason,
                )
                forgotten_ids.append(dep_id)
                visited.add(dep_id)
                queue.append(dep_id)
        return forgotten_ids

    # -- Dynamic Areas & Projections ------------------------------------------

    def _resolve_record_path(
        self, *, kind: str, scope_id: str, record_id: str, title: str, folder: str | None = None
    ) -> Path:
        norm = normalize_scope_id(scope_id)
        top = norm.split("/", 1)[0]
        area_folder = self.areas.get_area_folder(top)
        custom_subpath = sanitize_subpath(folder) if folder else None
        return record_vault_path(
            self.config,
            kind=kind,
            scope_id=norm,
            record_id=record_id,
            title=title,
            area_folder=area_folder,
            custom_subpath=custom_subpath,
        )

    def list_areas(
        self, *, client: ClientIdentity, ctx: dict[str, Any], payload: dict[str, Any], warnings: list[str]
    ) -> dict[str, Any]:
        all_areas = self.areas.list_areas()
        permitted = {
            slug: cfg for slug, cfg in all_areas.items() if scope_permitted(slug, ctx["allowed_scopes"])
        }
        return {"areas": permitted}

    def register_area(
        self,
        *,
        client: ClientIdentity,
        ctx: dict[str, Any],
        payload: dict[str, Any],
        warnings: list[str],
        idempotency_meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        slug = normalize_scope_id(str(payload.get("slug") or ""))
        if "/" in slug:
            raise MemoryServiceError("validation_failed", "register_area expects a top-level area slug without '/'")
        require_scope(slug, ctx["allowed_scopes"])
        subfolders = payload.get("subfolders")
        if subfolders is not None and not isinstance(subfolders, list):
            raise MemoryServiceError("validation_failed", "'subfolders' must be a list of folder names")
        entry = self.areas.register_area(
            slug=slug,
            folder=payload.get("folder"),
            description=str(payload.get("description") or ""),
            subfolders=[str(s) for s in subfolders] if subfolders is not None else None,
            has_tasks_dashboard=bool(payload.get("has_tasks_dashboard", True)),
            create_in_vault=True,
        )
        self.refresh_derived_views()
        return entry

    def refresh_derived_views(self) -> None:
        """Regenerate TODAY.md, dynamic per-area TASKS.md dashboards, and SUMMARY.md."""
        all_tasks = self.index.list_records(kind="task", include_archived=False)
        today_md = render_today_markdown(all_tasks, timezone=self.config.timezone)
        atomic_write_text(self.config.vault_dir / "TODAY.md", today_md)

        areas = self.areas.list_areas()
        dashboard_areas: dict[str, str] = {}
        for slug, cfg in areas.items():
            if cfg.get("has_tasks_dashboard", slug != "shared"):
                dashboard_areas[slug] = str(cfg["folder"])
        for task in all_tasks:
            top = task["scope_id"].split("/", 1)[0].strip().lower()
            if top not in dashboard_areas and top != "shared":
                dashboard_areas[top] = self.areas.get_area_folder(top)

        for slug, folder_name in dashboard_areas.items():
            area_tasks = [t for t in all_tasks if scope_permitted(t["scope_id"], [slug])]
            area_dir = ensure_within(self.config.vault_dir, self.config.vault_dir / folder_name)
            area_dir.mkdir(parents=True, exist_ok=True)
            atomic_write_text(area_dir / "TASKS.md", render_area_tasks_markdown(folder_name, area_tasks))

        summary_md = render_owner_summary_markdown(self.index)
        atomic_write_text(self.config.vault_dir / "SUMMARY.md", summary_md)

    def run_pending_consolidation(self, *, client: ClientIdentity, ctx: dict[str, Any]) -> list[dict[str, Any]]:
        """Process pending consolidation jobs synchronously (one at a time)."""
        processed: list[dict[str, Any]] = []
        for job in self.index.list_jobs(status="pending"):
            if job["job_type"] != "consolidate_session":
                continue
            if not scope_permitted(job["payload"]["scope_id"], ctx["allowed_scopes"]):
                continue
            processed.append(self._run_single_consolidation_job(job=job, client=client, ctx=ctx))
        return processed

    def _run_single_consolidation_job(
        self, *, job: dict[str, Any], client: ClientIdentity, ctx: dict[str, Any]
    ) -> dict[str, Any]:
        """Process one consolidation job with explicit per-proposal outcome accounting (R20)."""
        job_id = job["job_id"]
        ses_id = job["payload"]["session_id"]
        scope_id = job["payload"]["scope_id"]
        lease = (utc_now() + timedelta(seconds=120)).strftime("%Y-%m-%dT%H:%M:%SZ")
        self.index.update_job_status(job_id, "running", inc_attempts=True, lease_until=lease)

        try:
            evt_rows = self.index.list_session_events(ses_id)
            events = [
                json.loads(Path(r["file_path"]).read_text(encoding="utf-8"))
                for r in evt_rows
                if Path(r["file_path"]).is_file()
            ]
            relevant = self.index.list_records(kind="memory", scopes=[scope_id], include_archived=False)[:50]
            # Recency bounds extraction context, never the source identity lookup.
            by_id = {record["id"]: record for record in relevant}
            for event in events:
                for record in self.index.list_records_citing(event["id"]):
                    if record["kind"] == "memory" and record["scope_id"] == scope_id and not record["metadata"].get("archived"):
                        by_id[record["id"]] = record
            relevant = list(by_id.values())
            result = self.provider.consolidate(
                events=events,
                relevant_memories=relevant,
                schema_version="1.0",
                policy_constraints={"scope_id": scope_id, "timezone": self.config.timezone},
            )
            created: list[str] = []
            rejected: list[dict[str, Any]] = []
            for prop in result.proposals:
                # Deterministic replay key independent of list ordering (R20)
                prop_hash = sha256_bytes(canonical_json_bytes(prop))[:16]
                idem_key = f"consolidate:{job_id}:{prop_hash}"
                kind = prop.get("kind")
                if kind == "memory":
                    resp = self.dispatch(
                        client=client,
                        operation="create_memory",
                        context_id=ctx["context_id"],
                        idempotency_key=idem_key,
                        payload={
                            "type": prop.get("type"),
                            "scope_id": scope_id,
                            "title": prop.get("title"),
                            "body": prop.get("body"),
                            "origin": prop.get("origin"),
                            "status": prop.get("status", "current"),
                            "occurred_at": prop.get("occurred_at"),
                            "valid_from": prop.get("valid_from"),
                            "valid_until": prop.get("valid_until"),
                            "sources": prop.get("sources"),
                            "processing": result.provider_metadata,
                        },
                    )
                elif kind == "task":
                    resp = self.dispatch(
                        client=client,
                        operation="create_task",
                        context_id=ctx["context_id"],
                        idempotency_key=idem_key,
                        payload={
                            "scope_id": scope_id,
                            "title": prop.get("title"),
                            "body": prop.get("body") or prop.get("title"),
                            "origin": prop.get("origin", "assistant_proposal"),
                            "proposal": True,
                            "status": "inbox",
                            "sources": prop.get("sources"),
                        },
                    )
                else:
                    rejected.append({"proposal_hash": prop_hash, "error": f"Unsupported proposal kind: {kind}"})
                    continue

                if resp.get("ok"):
                    created.append(resp["data"]["record_id"])
                else:
                    rejected.append({"proposal_hash": prop_hash, "error": resp.get("error")})

            if rejected:
                err_msg = f"{len(rejected)} proposal(s) rejected during consolidation: {json.dumps(rejected)}"
                self.index.update_job_status(job_id, "failed", last_error=err_msg)
                return {"job_id": job_id, "status": "failed", "created_ids": created, "rejected": rejected}

            # Generate a sourced handoff summary memory and link it on the closed session
            handoff_id = self._ensure_session_handoff_summary(
                session_id=ses_id,
                scope_id=scope_id,
                events=events,
                created_ids=created,
                provider_metadata=result.provider_metadata,
                job_id=job_id,
                client=client,
                ctx=ctx,
            )

            self.index.update_job_status(job_id, "completed")
            self.index.set_meta("last_consolidation_at", utc_now_iso())
            return {
                "job_id": job_id,
                "status": "completed",
                "created_ids": created,
                "handoff_summary_id": handoff_id,
                "rejected": [],
            }
        except Exception as exc:
            next_state = "failed" if job["attempts"] + 1 >= job["max_attempts"] else "retry_wait"
            self.index.update_job_status(job_id, next_state, last_error=str(exc))
            return {"job_id": job_id, "status": next_state, "error": str(exc)}

    def _ensure_session_handoff_summary(
        self,
        *,
        session_id: str,
        scope_id: str,
        events: list[dict[str, Any]],
        created_ids: list[str],
        provider_metadata: dict[str, Any],
        job_id: str,
        client: ClientIdentity,
        ctx: dict[str, Any],
    ) -> str | None:
        """Create a sourced handoff summary memory and link it on the closed session record."""
        ses_rec = self.index.get_record(session_id)
        if ses_rec is None or not events:
            return None
        existing_handoff = ses_rec["metadata"].get("handoff_summary_id")
        if existing_handoff:
            return str(existing_handoff)

        sources = [{"record_id": e["id"]} for e in events[:32]]
        bullet_lines = [
            f"- [{e.get('speaker', 'unknown')}] {(e.get('content') or '').strip()[:240]}"
            for e in events[:20]
        ]
        if created_ids:
            bullet_lines.append(f"- Consolidated records: {', '.join(created_ids)}")
        coverage = ses_rec["metadata"].get("capture_coverage", "partial_events")
        body = (
            f"# Session Handoff — {ses_rec['title']}\n\n"
            f"Coverage: `{coverage}` ({len(events)} captured event(s)).\n\n"
            "## Captured Highlights\n" + "\n".join(bullet_lines)
        )
        sum_resp = self.dispatch(
            client=client,
            operation="create_memory",
            context_id=ctx["context_id"],
            idempotency_key=f"handoff:{job_id}:{session_id}",
            payload={
                "type": "summary",
                "scope_id": scope_id,
                "title": f"Handoff Summary: {ses_rec['title']}",
                "body": body,
                "origin": "observation",
                "status": "current",
                "sources": sources,
                "relations": [{"type": "summarizes", "target_id": session_id}],
                "processing": provider_metadata or None,
            },
        )
        if not sum_resp.get("ok"):
            error = sum_resp.get("error") or {}
            raise MemoryServiceError(
                "processing_failed",
                "Handoff summary creation failed: " + str(error.get("code", "unknown_error")),
                retryable=True,
            )

        handoff_id = sum_resp["data"]["record_id"]
        # Re-read session fresh and link handoff_summary_id + processing_checkpoint
        ses_fresh = self.index.get_record(session_id)
        if ses_fresh is None:
            return handoff_id
        target_path = Path(ses_fresh["file_path"])
        self._save_prior_revision(ses_fresh, target_path, actor=client.client_id, reason="Attached handoff summary")
        meta = dict(ses_fresh["metadata"])
        meta["handoff_summary_id"] = handoff_id
        meta["processing_checkpoint"] = len(events)
        meta["revision"] = int(meta["revision"]) + 1
        self.schemas.validate("session", meta)

        new_body = ses_fresh["body"].rstrip() + f"\n\n## Handoff Summary\n- [[{handoff_id}]]\n"
        rendered = render_markdown(meta, new_body)
        entry = self.journal.execute(
            operation="attach_handoff_summary",
            ops=[
                FileMutationOp(
                    path=target_path,
                    action="write",
                    after_content=rendered,
                    expected_before_hash=ses_fresh["content_hash"],
                )
            ],
            metadata={"session_id": session_id, "handoff_summary_id": handoff_id, "scope_id": scope_id},
        )
        self.journal.mark_projecting(entry["mutation_id"])
        self.index.upsert_record(
            record_id=session_id,
            kind="session",
            meta=meta,
            body=new_body,
            file_path=target_path,
            raw_hash=content_hash(rendered),
        )
        self.journal.mark_completed(entry["mutation_id"])
        return handoff_id

    def health(self) -> dict[str, Any]:
        usage = shutil.disk_usage(self.config.data_root)
        stats = self.index.stats()
        repair_ids = self.journal.list_repair_required()
        return {
            "status": "degraded" if repair_ids else "ok",
            "policy_version": self.config.policy_version,
            "timezone": self.config.timezone,
            "repair_required_mutations": repair_ids,
            "last_reconcile_at": self.index.get_meta("last_reconcile_at"),
            "disk_free_bytes": usage.free,
            **stats,
        }

    # -- Provenance & Revision Helpers ----------------------------------------

    def _save_prior_revision(self, rec: dict[str, Any], target_path: Path, *, actor: str, reason: str) -> None:
        raw_md = target_path.read_text(encoding="utf-8") if target_path.is_file() else ""
        self.journal.save_revision_snapshot(
            record_id=rec["id"],
            revision=rec["revision"],
            actor=actor,
            reason=reason,
            metadata=rec["metadata"],
            body=rec["body"],
            raw_markdown=raw_md,
        )

    def _resolve_source_scope(self, source_id: str) -> str | None:
        evt = self.index.get_event(source_id)
        if evt is not None:
            return evt["scope_id"]
        rec = self.index.get_record(source_id)
        if rec is not None:
            return rec["scope_id"]
        return None

    def _validate_sources(
        self,
        sources: Any,
        *,
        caller_scopes: list[str],
        target_scope: str,
        origin: str | None = None,
        record_type: str | None = None,
        status: str | None = None,
    ) -> None:
        """
        Validate every cited source exists, is not forgotten, is readable by the caller,
        does not broaden disclosure across scopes (R05, R06), matches any cited quote,
        and satisfies speaker/origin attribution rules (F07).
        """
        if not isinstance(sources, list) or not sources:
            raise MemoryServiceError("validation_failed", "At least one source reference is required")

        norm_target = normalize_scope_id(target_scope)
        has_user_attributed_source = False

        for s in sources:
            if not isinstance(s, dict) or not s.get("record_id"):
                raise MemoryServiceError("validation_failed", "Each source must be an object with 'record_id'")
            sid = str(s["record_id"])
            if self.index.is_tombstoned(record_id=sid):
                raise MemoryServiceError("validation_failed", "Cannot cite a forgotten/tombstoned source")

            src_scope: str | None = None
            src_text: str = ""
            evt = self.index.get_event(sid)
            if evt is not None:
                src_scope = evt["scope_id"]
                if evt.get("speaker") == "user":
                    has_user_attributed_source = True
                evt_path = Path(evt["file_path"])
                if evt_path.is_file():
                    src_text = str(json.loads(evt_path.read_text(encoding="utf-8")).get("content") or "")
            else:
                rec = self.index.get_record(sid)
                if rec is not None:
                    src_scope = rec["scope_id"]
                    if rec.get("origin") == "explicit_user_statement":
                        has_user_attributed_source = True
                    src_text = str(rec.get("body") or "")

            if src_scope is None:
                raise MemoryServiceError("validation_failed", f"Referenced source '{sid}' does not exist")

            # Caller must be authorized to access the cited source (R06)
            if not scope_permitted(src_scope, caller_scopes):
                raise MemoryServiceError("not_found_or_unavailable", "Referenced source not found or unavailable")

            # Disclosure inheritance: destination cannot be broader/different than source (unless source is 'shared')
            norm_src = normalize_scope_id(src_scope)
            if norm_src != "shared" and not scope_permitted(norm_target, [norm_src]):
                raise MemoryServiceError(
                    "validation_failed",
                    f"Cannot cite source from scope '{norm_src}' into '{norm_target}' without explicit sharing",
                )

            # Verify quoted passage against source content when provided (R05)
            quote = s.get("quote")
            if isinstance(quote, str) and quote.strip():
                if _norm_ws(quote) not in _norm_ws(src_text):
                    raise MemoryServiceError(
                        "validation_failed",
                        f"Cited quote was not found in source '{sid}'",
                    )

        # Speaker attribution & user-acceptance enforcement (F07)
        if origin == "explicit_user_statement" and not has_user_attributed_source:
            raise MemoryServiceError(
                "validation_failed",
                "origin 'explicit_user_statement' requires at least one user-authored source event or explicit user record",
            )
        if record_type == "decision" and status == "current" and not has_user_attributed_source:
            raise MemoryServiceError(
                "validation_failed",
                "An accepted 'current' decision requires evidence of user acceptance (cannot rely solely on assistant/tool proposals)",
            )

    _HANDLERS = {
        "vault_list": vault_handler("list"),
        "vault_read": vault_handler("read"),
        "vault_write": vault_handler("write"),
        "vault_mkdir": vault_handler("mkdir"),
        "vault_move": vault_handler("move"),
        "vault_copy": vault_handler("copy"),
        "vault_remove": vault_handler("remove"),
        "vault_rmdir": vault_handler("rmdir"),
        "start_session": start_session,
        "append_events": append_events,
        "end_session": end_session,
        "catalog_page": catalog_page,
        "search_memory": search_memory,
        "answer_memory": answer_memory,
        "read_page": read_page,
        "read_records": read_records,
        "create_memory": create_memory,
        "update_memory": update_memory,
        "create_task": create_task,
        "update_task": update_task,
        "ingest_document": ingest_document,
        "read_document": read_document,
        "sync_document": sync_document,
        "archive_record": archive_record,
        "forget_record": forget_record,
        "list_areas": list_areas,
        "register_area": register_area,
        "usage_metrics": usage_metrics,
    }
