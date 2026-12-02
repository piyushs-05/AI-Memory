"""Sync v2 domain/device enrollment policy and permission intersection (Section 4)."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .access import ClientIdentity
from .config import MemoryConfig
from .errors import MemoryServiceError
from .ids import utc_now_iso
from .index import scope_permitted
from .scopes import normalize_scope_id
from .storage import atomic_write_json
from .sync_models import _require_uuid

SYNC_V2_OPERATIONS = frozenset({"sync_v2_hello", "sync_v2_plan", "sync_v2_apply", "sync_v2_receipts", "sync_v2_status"})


@dataclass(frozen=True)
class DomainRegistration:
    domain_id: str
    scope_id: str
    project_id: str | None
    device_ids: tuple[str, ...]
    allowed_client_ids: tuple[str, ...]
    source_key_prefix: str
    permitted_operations: tuple[str, ...]
    max_file_bytes: int
    policy_generation: int
    enabled: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "scope_id": self.scope_id,
            "project_id": self.project_id,
            "device_ids": list(self.device_ids),
            "allowed_client_ids": list(self.allowed_client_ids),
            "source_key_prefix": self.source_key_prefix,
            "permitted_operations": list(self.permitted_operations),
            "max_file_bytes": self.max_file_bytes,
            "policy_generation": self.policy_generation,
            "enabled": self.enabled,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "DomainRegistration":
        return cls(
            domain_id=str(raw["domain_id"]),
            scope_id=normalize_scope_id(str(raw["scope_id"])),
            project_id=raw.get("project_id"),
            device_ids=tuple(str(d) for d in (raw.get("device_ids") or [])),
            allowed_client_ids=tuple(str(c) for c in (raw.get("allowed_client_ids") or [])),
            source_key_prefix=str(raw.get("source_key_prefix") or ""),
            permitted_operations=tuple(str(op) for op in (raw.get("permitted_operations") or sorted(SYNC_V2_OPERATIONS))),
            max_file_bytes=int(raw.get("max_file_bytes") or 25 * 1024 * 1024),
            policy_generation=int(raw.get("policy_generation") or 1),
            enabled=bool(raw.get("enabled", True)),
        )


class SyncDomainRegistry:
    """Server-side registry of enrolled Sync v2 domains in config/sync_domains.json."""

    def __init__(self, config: MemoryConfig) -> None:
        self._config = config

    @property
    def path(self) -> Path:
        return self._config.sync_domains_path

    def _load_raw(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"version": "2", "domains": {}}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _save_raw(self, raw: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        atomic_write_json(self.path, raw)
        if os.name != "nt":
            try:
                os.chmod(self.path, 0o600)
            except OSError:
                pass

    def register_domain(
        self,
        *,
        domain_id: str,
        scope_id: str,
        device_id: str,
        client_id: str,
        project_id: str | None = None,
        source_key_prefix: str = "",
        permitted_operations: list[str] | None = None,
        max_file_bytes: int | None = None,
    ) -> DomainRegistration:
        did = _require_uuid(domain_id, "domain_id")
        dev = _require_uuid(device_id, "device_id")
        norm_scope = normalize_scope_id(scope_id)
        raw = self._load_raw()
        domains = raw.setdefault("domains", {})
        existing = domains.get(did)
        if existing:
            prev = DomainRegistration.from_dict(existing)
            if prev.scope_id != norm_scope or prev.project_id != project_id:
                raise MemoryServiceError(
                    "validation_failed",
                    "Changing domain scope/project binding requires explicit migration",
                )
            devices = sorted(set(prev.device_ids) | {dev})
            clients = sorted(set(prev.allowed_client_ids) | {client_id})
            gen = prev.policy_generation + 1
            ops = list(prev.permitted_operations)
            cap = prev.max_file_bytes
        else:
            devices = [dev]
            clients = [client_id]
            gen = 1
            ops = sorted(set(permitted_operations or SYNC_V2_OPERATIONS) & SYNC_V2_OPERATIONS)
            cap = int(max_file_bytes or self._config.max_attachment_bytes)

        reg = DomainRegistration(
            domain_id=did,
            scope_id=norm_scope,
            project_id=project_id,
            device_ids=tuple(devices),
            allowed_client_ids=tuple(clients),
            source_key_prefix=source_key_prefix,
            permitted_operations=tuple(ops),
            max_file_bytes=cap,
            policy_generation=gen,
            enabled=True,
        )
        domains[did] = {**reg.to_dict(), "updated_at": utc_now_iso()}
        self._save_raw(raw)
        return reg

    def revoke_domain(self, domain_id: str) -> bool:
        raw = self._load_raw()
        domains = raw.get("domains") or {}
        if domain_id not in domains:
            return False
        domains[domain_id]["enabled"] = False
        domains[domain_id]["policy_generation"] = int(domains[domain_id].get("policy_generation", 1)) + 1
        domains[domain_id]["updated_at"] = utc_now_iso()
        self._save_raw(raw)
        return True

    def get_domain(self, domain_id: str) -> DomainRegistration | None:
        raw = self._load_raw()
        entry = (raw.get("domains") or {}).get(domain_id)
        if not entry:
            return None
        return DomainRegistration.from_dict(entry)

    def authorize(
        self,
        *,
        client: ClientIdentity,
        device_id: str,
        domain_id: str,
        operation: str,
        hide_existence: bool = True,
    ) -> DomainRegistration:
        """
        Enforce BOTH credential scope permissions AND registered domain/device membership (I02, T09).
        Never discloses whether an unregistered or unauthorized domain exists.
        """
        if operation not in SYNC_V2_OPERATIONS:
            raise MemoryServiceError("forbidden", "Unsupported sync operation")

        # Require client identity to be explicitly allowed for sync_v2 (or owner '*')
        allowed_ops = getattr(client, "allowed_operations", None)
        if allowed_ops is not None and operation not in allowed_ops:
            raise MemoryServiceError("forbidden", "Credential does not permit this sync operation")

        reg = self.get_domain(domain_id)
        if reg is None or not reg.enabled:
            code = "not_found_or_unavailable" if hide_existence else "forbidden"
            raise MemoryServiceError(code, "Domain is not registered or unavailable")

        if device_id not in reg.device_ids:
            code = "not_found_or_unavailable" if hide_existence else "forbidden"
            raise MemoryServiceError(code, "Device is not enrolled for this domain")

        if reg.allowed_client_ids and client.client_id not in reg.allowed_client_ids:
            code = "not_found_or_unavailable" if hide_existence else "forbidden"
            raise MemoryServiceError(code, "Client credential is not bound to this domain")

        if operation not in reg.permitted_operations:
            raise MemoryServiceError("forbidden", "Operation not permitted for this domain")

        if not scope_permitted(reg.scope_id, list(client.allowed_scopes)):
            code = "not_found_or_unavailable" if hide_existence else "forbidden"
            raise MemoryServiceError(code, "Credential scope does not permit this domain")

        return reg
