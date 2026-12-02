"""Standardized error codes and exception type (Design Section 9.3)."""

from __future__ import annotations

from typing import Any

ERROR_CODES = frozenset(
    {
        "authentication_required",
        "context_required",
        "context_expired",
        "policy_refresh_required",
        "not_found_or_unavailable",
        "validation_failed",
        "revision_conflict",
        "idempotency_conflict",
        "source_conflict",
        "temporarily_unavailable",
        "processing_failed",
        # Retrieval, document sync, answering & telemetry codes
        "invalid_detail_level",
        "invalid_query",
        "document_processing",
        "document_extraction_failed",
        "document_cursor_invalid",
        "answer_provider_unavailable",
        "external_processing_not_allowed",
        "answer_validation_failed",
        "source_key_invalid",
        "document_hash_mismatch",
        "document_revision_conflict",
        "metrics_forbidden",
        # Sync v2 codes
        "too_large",
        "rate_limited",
        "migration_required",
        "receipt_expired",
        "repair_required",
        "forbidden",
    }
)


class MemoryServiceError(Exception):
    """Domain error mapped directly to the logical operation error envelope."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
        http_status: int | None = None,
    ) -> None:
        if code not in ERROR_CODES:
            raise ValueError(f"Unsupported error code: {code}")
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.details = details
        self.http_status = http_status or _DEFAULT_HTTP_STATUS[code]

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "retryable": self.retryable,
        }
        if self.details is not None:
            payload["details"] = self.details
        return payload


_DEFAULT_HTTP_STATUS: dict[str, int] = {
    "authentication_required": 401,
    "context_required": 400,
    "context_expired": 401,
    "policy_refresh_required": 409,
    "not_found_or_unavailable": 404,
    "validation_failed": 400,
    "revision_conflict": 409,
    "idempotency_conflict": 409,
    "source_conflict": 409,
    "temporarily_unavailable": 503,
    "processing_failed": 500,
    "invalid_detail_level": 400,
    "invalid_query": 400,
    "document_processing": 503,
    "document_extraction_failed": 422,
    "document_cursor_invalid": 400,
    "answer_provider_unavailable": 503,
    "external_processing_not_allowed": 403,
    "answer_validation_failed": 500,
    "source_key_invalid": 400,
    "document_hash_mismatch": 400,
    "document_revision_conflict": 409,
    "metrics_forbidden": 403,
    "too_large": 413,
    "rate_limited": 429,
    "migration_required": 409,
    "receipt_expired": 410,
    "repair_required": 409,
    "forbidden": 403,
}
