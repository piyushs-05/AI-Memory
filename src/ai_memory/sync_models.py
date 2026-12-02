"""Typed DTOs, strict JSON decoding, canonical digests, and validators for Sync v2."""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from dataclasses import dataclass, field
from typing import Any

from .documents import normalize_source_key
from .errors import MemoryServiceError
from .ids import canonical_json_bytes

SYNC_PROTOCOL_VERSION = 2
MAX_PLAN_ITEMS = 100
MAX_PLAN_BYTES = 256 * 1024  # 256 KiB
MAX_RECEIPT_IDS = 100
MAX_TITLE_CHARS = 512
MAX_SOURCE_KEY_BYTES = 512

ALLOWED_MEDIA_TYPES = frozenset(
    {
        "text/markdown",
        "text/plain",
        "text/x-markdown",
        "text/csv",
        "application/json",
        "application/pdf",
        "application/octet-stream",
    }
)

_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_PLAN_TOP_FIELDS = frozenset({"version", "device_id", "domain_id", "items"})
_PLAN_ITEM_FIELDS = frozenset(
    {
        "source_key",
        "sha256",
        "size_bytes",
        "media_type",
        "title",
        "project_id",
        "expected_write_version",
        "metadata_sha256",
    }
)
_APPLY_TOP_FIELDS = frozenset({"version", "device_id", "domain_id", "items"})
_APPLY_ITEM_FIELDS = frozenset(
    {
        "operation_id",
        "source_key",
        "expected_write_version",
        "sha256",
        "size_bytes",
        "media_type",
        "title",
        "project_id",
        "content_base64",
    }
)
_RECEIPTS_TOP_FIELDS = frozenset({"version", "device_id", "domain_id", "operation_ids"})


def _reject_dup_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
        if k in out:
            raise MemoryServiceError("validation_failed", f"Duplicate JSON object key: '{k}'")
        out[k] = v
    return out


def _reject_non_finite(val: str) -> Any:
    raise MemoryServiceError("validation_failed", f"Non-finite JSON number rejected: {val}")


def loads_strict_json(raw: bytes | str) -> dict[str, Any]:
    """Decode JSON strictly: reject duplicate object keys and NaN/Infinity constants."""
    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
    try:
        parsed = json.loads(
            text,
            object_pairs_hook=_reject_dup_keys,
            parse_constant=_reject_non_finite,
        )
    except MemoryServiceError:
        raise
    except Exception as exc:
        raise MemoryServiceError("validation_failed", f"Malformed JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise MemoryServiceError("validation_failed", "Request body must be a JSON object")
    return parsed


def _require_uuid(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not _UUID_RE.match(value):
        raise MemoryServiceError("validation_failed", f"'{field_name}' must be a canonical lowercase UUID")
    return value


def _require_sha256(value: Any, field_name: str = "sha256") -> str:
    if not isinstance(value, str) or not _SHA256_RE.match(value):
        raise MemoryServiceError("validation_failed", f"'{field_name}' must be 64 lowercase hex characters")
    return value


def _require_nonneg_int(value: Any, field_name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise MemoryServiceError("validation_failed", f"'{field_name}' must be a non-negative integer")
    return value


def _require_optional_version(value: Any, field_name: str = "expected_write_version") -> int | None:
    if value is None:
        return None
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise MemoryServiceError("validation_failed", f"'{field_name}' must be an integer >= 1 or null")
    return value


def _require_title(value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > MAX_TITLE_CHARS:
        raise MemoryServiceError(
            "validation_failed", f"'title' must be a non-empty string <= {MAX_TITLE_CHARS} characters"
        )
    return value.strip()


def _require_media_type(value: Any) -> str:
    if not isinstance(value, str):
        raise MemoryServiceError("validation_failed", "'media_type' must be a string")
    base = value.split(";", 1)[0].strip().lower()
    if base not in ALLOWED_MEDIA_TYPES:
        raise MemoryServiceError("validation_failed", f"Unsupported media_type: '{value}'")
    return base


def _require_optional_project_id(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip() or not value.startswith("prj_"):
        raise MemoryServiceError("validation_failed", "'project_id' must be null or a valid prj_* ID")
    return value.strip()


def normalize_v2_source_key(raw_key: Any) -> str:
    """Validate and NFC-normalize a relative POSIX source_key with UTF-8 byte cap."""
    if not isinstance(raw_key, str):
        raise MemoryServiceError("source_key_invalid", "source_key must be a string")
    nfc = unicodedata.normalize("NFC", raw_key)
    if len(nfc.encode("utf-8")) > MAX_SOURCE_KEY_BYTES:
        raise MemoryServiceError("source_key_invalid", f"source_key exceeds {MAX_SOURCE_KEY_BYTES} UTF-8 bytes")
    return normalize_source_key(nfc)


def compute_metadata_sha256(*, title: str, media_type: str, project_id: str | None) -> str:
    """Deterministic SHA-256 of user-controlled synced metadata fields."""
    payload = {"title": title, "media_type": media_type, "project_id": project_id}
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


def canonical_item_digest(
    *,
    version: int,
    domain_id: str,
    source_key: str,
    expected_write_version: int | None,
    sha256: str,
    size_bytes: int,
    media_type: str,
    title: str,
    project_id: str | None,
) -> str:
    """Canonical per-item request digest excluding transport framing and base64 spelling (Section 7)."""
    payload = {
        "version": version,
        "domain_id": domain_id,
        "source_key": source_key,
        "expected_write_version": expected_write_version,
        "sha256": sha256,
        "size_bytes": size_bytes,
        "media_type": media_type,
        "title": title,
        "project_id": project_id,
    }
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()


@dataclass(frozen=True)
class PlanItem:
    source_key: str
    sha256: str
    size_bytes: int
    media_type: str
    title: str
    project_id: str | None
    expected_write_version: int | None
    metadata_sha256: str


@dataclass(frozen=True)
class PlanRequest:
    version: int
    device_id: str
    domain_id: str
    items: tuple[PlanItem, ...]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "PlanRequest":
        unknown = set(data.keys()) - _PLAN_TOP_FIELDS
        if unknown:
            raise MemoryServiceError("validation_failed", f"Unknown fields in plan request: {sorted(unknown)}")
        ver = data.get("version")
        if ver != SYNC_PROTOCOL_VERSION or isinstance(ver, bool):
            raise MemoryServiceError("validation_failed", f"Unsupported sync protocol version: {ver}")
        device_id = _require_uuid(data.get("device_id"), "device_id")
        domain_id = _require_uuid(data.get("domain_id"), "domain_id")
        raw_items = data.get("items")
        if not isinstance(raw_items, list) or not raw_items or len(raw_items) > MAX_PLAN_ITEMS:
            raise MemoryServiceError("validation_failed", f"items must be a list of 1..{MAX_PLAN_ITEMS} objects")

        parsed: list[PlanItem] = []
        for idx, item in enumerate(raw_items):
            if not isinstance(item, dict):
                raise MemoryServiceError("validation_failed", f"Plan item {idx} must be an object")
            u = set(item.keys()) - _PLAN_ITEM_FIELDS
            if u:
                raise MemoryServiceError("validation_failed", f"Unknown fields in plan item {idx}: {sorted(u)}")
            skey = normalize_v2_source_key(item.get("source_key"))
            sha = _require_sha256(item.get("sha256"), "sha256")
            size = _require_nonneg_int(item.get("size_bytes"), "size_bytes")
            mtype = _require_media_type(item.get("media_type"))
            title = _require_title(item.get("title"))
            proj = _require_optional_project_id(item.get("project_id"))
            exp_wv = _require_optional_version(item.get("expected_write_version"))
            msha = _require_sha256(item.get("metadata_sha256"), "metadata_sha256") if "metadata_sha256" in item else compute_metadata_sha256(title=title, media_type=mtype, project_id=proj)
            parsed.append(
                PlanItem(
                    source_key=skey,
                    sha256=sha,
                    size_bytes=size,
                    media_type=mtype,
                    title=title,
                    project_id=proj,
                    expected_write_version=exp_wv,
                    metadata_sha256=msha,
                )
            )
        return cls(version=SYNC_PROTOCOL_VERSION, device_id=device_id, domain_id=domain_id, items=tuple(parsed))


@dataclass(frozen=True)
class ApplyItem:
    operation_id: str
    source_key: str
    expected_write_version: int | None
    sha256: str
    size_bytes: int
    media_type: str
    title: str
    project_id: str | None
    content_base64: str
    request_digest: str


@dataclass(frozen=True)
class ApplyRequest:
    version: int
    device_id: str
    domain_id: str
    items: tuple[ApplyItem, ...]

    @classmethod
    def from_dict(cls, data: dict[str, Any], *, max_items: int = 32) -> "ApplyRequest":
        unknown = set(data.keys()) - _APPLY_TOP_FIELDS
        if unknown:
            raise MemoryServiceError("validation_failed", f"Unknown fields in apply request: {sorted(unknown)}")
        ver = data.get("version")
        if ver != SYNC_PROTOCOL_VERSION or isinstance(ver, bool):
            raise MemoryServiceError("validation_failed", f"Unsupported sync protocol version: {ver}")
        device_id = _require_uuid(data.get("device_id"), "device_id")
        domain_id = _require_uuid(data.get("domain_id"), "domain_id")
        raw_items = data.get("items")
        if not isinstance(raw_items, list) or not raw_items or len(raw_items) > max_items:
            raise MemoryServiceError("validation_failed", f"items must be a list of 1..{max_items} objects")

        parsed: list[ApplyItem] = []
        seen_ops: set[str] = set()
        seen_keys: set[str] = set()
        for idx, item in enumerate(raw_items):
            if not isinstance(item, dict):
                raise MemoryServiceError("validation_failed", f"Apply item {idx} must be an object")
            u = set(item.keys()) - _APPLY_ITEM_FIELDS
            if u:
                raise MemoryServiceError("validation_failed", f"Unknown fields in apply item {idx}: {sorted(u)}")
            op_id = _require_uuid(item.get("operation_id"), "operation_id")
            skey = normalize_v2_source_key(item.get("source_key"))
            if op_id in seen_ops:
                raise MemoryServiceError("validation_failed", f"Duplicate operation_id in batch: {op_id}")
            if skey in seen_keys:
                raise MemoryServiceError("validation_failed", f"Duplicate source_key in batch: {skey}")
            seen_ops.add(op_id)
            seen_keys.add(skey)

            exp_wv = _require_optional_version(item.get("expected_write_version"))
            sha = _require_sha256(item.get("sha256"), "sha256")
            size = _require_nonneg_int(item.get("size_bytes"), "size_bytes")
            mtype = _require_media_type(item.get("media_type"))
            title = _require_title(item.get("title"))
            proj = _require_optional_project_id(item.get("project_id"))
            b64 = item.get("content_base64")
            if not isinstance(b64, str):
                raise MemoryServiceError("validation_failed", f"Apply item {idx} requires string 'content_base64'")

            digest = canonical_item_digest(
                version=SYNC_PROTOCOL_VERSION,
                domain_id=domain_id,
                source_key=skey,
                expected_write_version=exp_wv,
                sha256=sha,
                size_bytes=size,
                media_type=mtype,
                title=title,
                project_id=proj,
            )
            parsed.append(
                ApplyItem(
                    operation_id=op_id,
                    source_key=skey,
                    expected_write_version=exp_wv,
                    sha256=sha,
                    size_bytes=size,
                    media_type=mtype,
                    title=title,
                    project_id=proj,
                    content_base64=b64,
                    request_digest=digest,
                )
            )
        return cls(version=SYNC_PROTOCOL_VERSION, device_id=device_id, domain_id=domain_id, items=tuple(parsed))


@dataclass(frozen=True)
class ReceiptsRequest:
    version: int
    device_id: str
    domain_id: str
    operation_ids: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReceiptsRequest":
        unknown = set(data.keys()) - _RECEIPTS_TOP_FIELDS
        if unknown:
            raise MemoryServiceError("validation_failed", f"Unknown fields in receipts request: {sorted(unknown)}")
        ver = data.get("version")
        if ver != SYNC_PROTOCOL_VERSION or isinstance(ver, bool):
            raise MemoryServiceError("validation_failed", f"Unsupported sync protocol version: {ver}")
        device_id = _require_uuid(data.get("device_id"), "device_id")
        domain_id = _require_uuid(data.get("domain_id"), "domain_id")
        raw_ids = data.get("operation_ids")
        if not isinstance(raw_ids, list) or not raw_ids or len(raw_ids) > MAX_RECEIPT_IDS:
            raise MemoryServiceError("validation_failed", f"operation_ids must be a list of 1..{MAX_RECEIPT_IDS} UUIDs")
        ids = tuple(_require_uuid(oid, "operation_id") for oid in raw_ids)
        return cls(version=SYNC_PROTOCOL_VERSION, device_id=device_id, domain_id=domain_id, operation_ids=ids)
