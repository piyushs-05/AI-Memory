"""Sync v2 client orchestration engine: scan, plan, apply, retry backoff, and recovery (Sections 7-8)."""

from __future__ import annotations

import base64
import random
from typing import Any, Callable

from ..ids import utc_now_iso
from ..sync_models import MAX_PLAN_ITEMS, SYNC_PROTOCOL_VERSION
from .config import ClientSyncConfig, DomainConfig
from .queue import ClientQueue
from .scan import FileScanner
from .transport import SyncTransport, TransportError


class SyncEngine:
    """
    Deterministic upload-only Sync v2 engine.
    Owns retries, full-jitter exponential backoff, offline transition, and receipt recovery.
    """

    def __init__(
        self,
        *,
        config: ClientSyncConfig,
        queue: ClientQueue,
        transport: SyncTransport,
        scanner: FileScanner | None = None,
        rng: Callable[[float, float], float] | None = None,
        now_iso_fn: Callable[[], str] | None = None,
    ) -> None:
        self._config = config
        self._queue = queue
        self._transport = transport
        self._scanner = scanner or FileScanner()
        self._rng = rng or random.uniform
        self._now_iso = now_iso_fn or utc_now_iso
        self._consecutive_transport_failures = 0
        self.offline = False

    def _backoff_delay(self, attempt: int, retry_after_s: float | None = None) -> float:
        if retry_after_s is not None:
            return max(1.0, min(300.0, retry_after_s))
        cap = min(300.0, float(2 ** min(attempt, 9)))
        return max(1.0, self._rng(0.0, cap))

    def sync_once(
        self,
        *,
        domain_ids: list[str] | None = None,
        selected_keys: list[str] | None = None,
        force_rehash: bool = False,
    ) -> dict[str, Any]:
        """Run one complete scan -> recover -> plan -> apply cycle across enabled domains."""
        with self._queue.sender_lock(blocking=False) as acquired:
            if not acquired:
                return {"ok": False, "exit_code": 2, "error": "another_sender_active", "domains": []}

            self._queue.recover_inflight_on_startup()
            target_domains = [
                d
                for d in self._config.domains
                if d.enabled and (domain_ids is None or d.domain_id in domain_ids)
            ]

            domain_reports: list[dict[str, Any]] = []
            any_pending = False
            any_conflict = False
            any_auth_error = False

            for domain in target_domains:
                self._queue.upsert_domain(domain)
                rep = self._sync_domain(domain, selected_keys=selected_keys, force_rehash=force_rehash)
                domain_reports.append(rep)
                if rep.get("auth_blocked"):
                    any_auth_error = True
                if rep.get("conflicts", 0) > 0 or rep.get("rejected", 0) > 0:
                    any_conflict = True
                if rep.get("pending", 0) > 0 or not rep.get("root_available", True) or self.offline:
                    any_pending = True

            if any_auth_error:
                exit_code = 4
            elif any_conflict:
                exit_code = 3
            elif any_pending:
                exit_code = 2
            else:
                exit_code = 0

            return {
                "ok": exit_code == 0,
                "exit_code": exit_code,
                "offline": self.offline,
                "domains": domain_reports,
            }

    def _sync_domain(
        self,
        domain: DomainConfig,
        *,
        selected_keys: list[str] | None,
        force_rehash: bool,
    ) -> dict[str, Any]:
        # 1. Local scan & snapshot
        known = self._queue.list_known_files(domain.domain_id)
        scan = self._scanner.scan(
            domain, selected_keys=selected_keys, known_files=known, force_rehash=force_rehash
        )
        enqueued = 0
        backpressure = 0
        for snap in scan.changed_snapshots:
            res = self._queue.enqueue_snapshot(domain, snap)
            if res["action"] == "queued":
                enqueued += 1
            elif res["action"] == "backpressure":
                backpressure += 1

        # 2. Check server capabilities (hello) & resolve outcome_unknown receipts first
        max_batch_items = 1
        max_batch_bytes = 8 * 1024 * 1024
        try:
            caps = self._transport.hello({"device_id": self._config.device_id, "domain_id": domain.domain_id})
            self._consecutive_transport_failures = 0
            self.offline = False
            limits = caps.get("limits") or {}
            max_batch_items = max(1, int(limits.get("max_batch_items") or 1))
            max_batch_bytes = max(1, int(limits.get("max_batch_bytes") or 8 * 1024 * 1024))
        except TransportError as exc:
            return self._handle_transport_failure(domain, scan, exc)

        # 3. Resolve outcome_unknown operations via /receipts (T03, T12)
        unknown_ops = self._queue.list_outcome_unknown(domain.domain_id)
        if unknown_ops:
            try:
                rec_resp = self._transport.receipts(
                    {
                        "version": SYNC_PROTOCOL_VERSION,
                        "device_id": self._config.device_id,
                        "domain_id": domain.domain_id,
                        "operation_ids": [op["operation_id"] for op in unknown_ops],
                    }
                )
                by_oid = {r["operation_id"]: r for r in (rec_resp.get("results") or [])}
                for op in unknown_ops:
                    r = by_oid.get(op["operation_id"])
                    if r and r.get("found") and r.get("receipt"):
                        rc = r["receipt"]
                        st = rc.get("status")
                        if st in ("committed", "unchanged"):
                            self._queue.mark_acknowledged(op["operation_id"], rc)
                        elif st == "conflict":
                            self._queue.mark_terminal_error(
                                op["operation_id"], state="conflict", error_code="revision_conflict", receipt=rc
                            )
                        else:
                            self._queue.mark_terminal_error(
                                op["operation_id"],
                                state="rejected",
                                error_code=str(rc.get("error_code") or "rejected"),
                                receipt=rc,
                            )
                    elif r and r.get("expired"):
                        self._queue.mark_terminal_error(
                            op["operation_id"], state="rejected", error_code="receipt_expired"
                        )
                    else:
                        # Receipt missing on server -> exact replay via retry_wait
                        self._queue.mark_retry_wait(
                            op["operation_id"],
                            delay_seconds=self._backoff_delay(op["attempt_count"]),
                            error_code="receipt_missing_replay",
                        )
            except TransportError as exc:
                return self._handle_transport_failure(domain, scan, exc)

        # 4. Claim due operations, plan first to skip unchanged, then apply
        committed = 0
        unchanged = 0
        conflicts = 0
        rejected = 0
        auth_blocked = False

        while True:
            due = self._queue.claim_due(
                domain.domain_id,
                now_iso=self._now_iso(),
                limit=min(max_batch_items, MAX_PLAN_ITEMS),
                max_bytes=max_batch_bytes,
            )
            if not due:
                break

            # Plan step to avoid uploading already-unchanged files (T16)
            to_apply = list(due)
            try:
                plan_resp = self._transport.plan(
                    {
                        "version": SYNC_PROTOCOL_VERSION,
                        "device_id": self._config.device_id,
                        "domain_id": domain.domain_id,
                        "items": [
                            {
                                "source_key": op["source_key"],
                                "sha256": op["request"]["sha256"],
                                "size_bytes": op["request"]["size_bytes"],
                                "media_type": op["request"]["media_type"],
                                "title": op["request"]["title"],
                                "project_id": op["request"].get("project_id"),
                                "expected_write_version": op["request"].get("expected_write_version"),
                                "metadata_sha256": op["request"]["metadata_sha256"],
                            }
                            for op in due
                        ],
                    }
                )
                plan_by_key = {r["source_key"]: r for r in (plan_resp.get("results") or [])}
                to_apply = []
                for op in due:
                    pr = plan_by_key.get(op["source_key"])
                    if pr and pr.get("decision") == "unchanged":
                        self._queue.mark_acknowledged(op["operation_id"], pr)
                        unchanged += 1
                    elif pr and pr.get("decision") == "conflict" and op["attempt_count"] == 1:
                        # Only short-circuit fresh conflict; retries of sent ops still go to apply for receipt check
                        self._queue.mark_terminal_error(
                            op["operation_id"], state="conflict", error_code="revision_conflict", receipt=pr
                        )
                        conflicts += 1
                    else:
                        to_apply.append(op)
            except TransportError as exc:
                self._queue.mark_outcome_unknown([op["operation_id"] for op in due], exc.error_code)
                if not exc.retryable and exc.http_status in (401, 403):
                    for op in due:
                        self._queue.mark_terminal_error(
                            op["operation_id"], state="blocked_auth", error_code=exc.error_code
                        )
                    auth_blocked = True
                break

            if not to_apply:
                continue

            # Apply step: base64-encode strictly at transport send time (I01)
            apply_payload = {
                "version": SYNC_PROTOCOL_VERSION,
                "device_id": self._config.device_id,
                "domain_id": domain.domain_id,
                "items": [
                    {
                        "operation_id": op["operation_id"],
                        "source_key": op["source_key"],
                        "expected_write_version": op["request"].get("expected_write_version"),
                        "sha256": op["request"]["sha256"],
                        "size_bytes": op["request"]["size_bytes"],
                        "media_type": op["request"]["media_type"],
                        "title": op["request"]["title"],
                        "project_id": op["request"].get("project_id"),
                        "content_base64": base64.b64encode(op["payload"]).decode("ascii"),
                    }
                    for op in to_apply
                ],
            }
            try:
                apply_resp = self._transport.apply(apply_payload)
                self._consecutive_transport_failures = 0
                self.offline = False
            except TransportError as exc:
                if exc.http_status in (401, 403):
                    for op in to_apply:
                        self._queue.mark_terminal_error(
                            op["operation_id"], state="blocked_auth", error_code=exc.error_code
                        )
                    auth_blocked = True
                elif exc.retryable:
                    self._queue.mark_outcome_unknown([op["operation_id"] for op in to_apply], exc.error_code)
                    self._consecutive_transport_failures += 1
                    if self._consecutive_transport_failures >= 10:
                        self.offline = True
                else:
                    for op in to_apply:
                        self._queue.mark_terminal_error(
                            op["operation_id"], state="rejected", error_code=exc.error_code
                        )
                    rejected += len(to_apply)
                break

            res_by_oid = {r["operation_id"]: r for r in (apply_resp.get("results") or [])}
            for op in to_apply:
                r = res_by_oid.get(op["operation_id"])
                if r is None:
                    self._queue.mark_outcome_unknown([op["operation_id"]], "missing_item_outcome")
                    continue
                st = r.get("status")
                if st == "committed":
                    self._queue.mark_acknowledged(op["operation_id"], r)
                    committed += 1
                elif st == "unchanged":
                    self._queue.mark_acknowledged(op["operation_id"], r)
                    unchanged += 1
                elif st == "conflict":
                    self._queue.mark_terminal_error(
                        op["operation_id"], state="conflict", error_code="revision_conflict", receipt=r
                    )
                    conflicts += 1
                elif st == "repair_required":
                    self._queue.mark_terminal_error(
                        op["operation_id"], state="conflict", error_code="repair_required", receipt=r
                    )
                    conflicts += 1
                else:
                    self._queue.mark_terminal_error(
                        op["operation_id"],
                        state="rejected",
                        error_code=str(r.get("error_code") or "rejected"),
                        receipt=r,
                    )
                    rejected += 1

        summary = self._queue.status_summary(domain.domain_id)
        return {
            "domain_id": domain.domain_id,
            "root_available": scan.root_available,
            "scan_complete": scan.scan_complete,
            "enqueued": enqueued,
            "backpressure": backpressure,
            "committed": committed,
            "unchanged": unchanged,
            "conflicts": conflicts + summary["conflict"],
            "rejected": rejected + summary["rejected"],
            "pending": summary["queued"] + summary["sending"] + summary["outcome_unknown"] + summary["retry_wait"],
            "auth_blocked": auth_blocked or summary["blocked_auth"] > 0,
            "scan_errors": len(scan.errors),
        }

    def _handle_transport_failure(self, domain: DomainConfig, scan: Any, exc: TransportError) -> dict[str, Any]:
        if exc.http_status in (401, 403):
            return {
                "domain_id": domain.domain_id,
                "root_available": scan.root_available,
                "scan_complete": scan.scan_complete,
                "auth_blocked": True,
                "error_code": exc.error_code,
            }
        self._consecutive_transport_failures += 1
        if self._consecutive_transport_failures >= 10:
            self.offline = True
        summary = self._queue.status_summary(domain.domain_id)
        return {
            "domain_id": domain.domain_id,
            "root_available": scan.root_available,
            "scan_complete": scan.scan_complete,
            "pending": summary["queued"] + summary["sending"] + summary["outcome_unknown"] + summary["retry_wait"],
            "offline": True,
            "error_code": exc.error_code,
        }
