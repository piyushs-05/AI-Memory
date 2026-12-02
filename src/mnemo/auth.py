"""Bearer token authentication and scope authorization."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets

from .config import VALID_SCOPES


@dataclass(frozen=True)
class Principal:
    label: str
    allowed_scopes: tuple[str, ...]

    def permitted_scopes(self, requested: list[str] | str | None = None) -> list[str]:
        base = list(VALID_SCOPES) if "*" in self.allowed_scopes else [s for s in VALID_SCOPES if s in self.allowed_scopes]
        if requested is None:
            return base
        req_list = [requested] if isinstance(requested, str) else list(requested)
        wanted = {s.strip().lower() for s in req_list if s and s.strip()}
        if not wanted or "*" in wanted:
            return base
        return [s for s in base if s in wanted]

    def can_access(self, scope: str) -> bool:
        norm = scope.strip().lower()
        return "*" in self.allowed_scopes or norm in self.allowed_scopes


def _sha256(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


class AuthStore:
    """Stores only SHA-256 token digests in config/credentials.json (0600)."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict:
        if not self.path.is_file():
            return {"version": "2", "clients": []}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _save(self, data: dict) -> None:
        self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self.path)
        if os.name != "nt":
            os.chmod(self.path, 0o600)

    def create_token(self, *, label: str, scopes: list[str]) -> tuple[Principal, str]:
        token = f"mnm_{secrets.token_urlsafe(32)}"
        norm_scopes = sorted({s.strip().lower() for s in scopes if s.strip()})
        if not norm_scopes:
            raise ValueError("At least one scope is required")
        data = self._load()
        # Replace existing unrevoked entry with same label if re-provisioning
        clients = [c for c in data.get("clients", []) if c.get("label") != label]
        clients.append(
            {
                "label": label,
                "token_sha256": _sha256(token),
                "allowed_scopes": norm_scopes,
                "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "revoked": False,
            }
        )
        data["clients"] = clients
        self._save(data)
        return Principal(label=label, allowed_scopes=tuple(norm_scopes)), token

    def register_existing_hash(self, *, label: str, token_sha256: str, scopes: list[str]) -> None:
        """Preserve existing client tokens during v1 -> v2 migration without re-issuing secrets."""
        data = self._load()
        clients = [c for c in data.get("clients", []) if c.get("token_sha256") != token_sha256]
        clients.append(
            {
                "label": label,
                "token_sha256": token_sha256,
                "allowed_scopes": sorted({s.strip().lower() for s in scopes if s.strip()}),
                "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "revoked": False,
            }
        )
        data["clients"] = clients
        self._save(data)

    def authenticate(self, token: str | None) -> Principal:
        if not token or not token.strip():
            raise PermissionError("Missing bearer token")
        digest = _sha256(token.strip())
        for entry in self._load().get("clients", []):
            if entry.get("revoked"):
                continue
            expected = entry.get("token_sha256", "")
            if expected and hmac.compare_digest(digest, expected):
                return Principal(
                    label=str(entry.get("label", "client")),
                    allowed_scopes=tuple(entry.get("allowed_scopes") or ()),
                )
        raise PermissionError("Invalid or revoked bearer token")
