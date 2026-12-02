"""Client configuration, state root resolution, and enrollment root guards (Section 4)."""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..errors import MemoryServiceError
from ..storage import atomic_write_json

DEFAULT_EXTENSIONS = (".md", ".markdown", ".txt", ".pdf")


def default_state_root() -> Path:
    """Return local client state root (always on local filesystem, never on UNC/network share)."""
    override = os.environ.get("MNEMO_SYNC_STATE_DIR")
    if override:
        return Path(override).expanduser().resolve()
    if os.name == "nt":
        base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
        return (Path(base) / "Mnemo" / "Sync").resolve()
    xdg = os.environ.get("XDG_STATE_HOME")
    if xdg:
        return (Path(xdg) / "mnemo" / "sync").resolve()
    return (Path.home() / ".local" / "state" / "mnemo" / "sync").resolve()


def validate_enrollment_root(root_path: Path, existing_roots: list[Path] | None = None) -> Path:
    """
    Validate a domain sync root (Section 4 & T10):
    - Rejects missing root, filesystem root, user home root, symlinks/reparse points, and overlapping roots.
    """
    raw = Path(root_path).expanduser()
    if raw.is_symlink():
        raise MemoryServiceError("validation_failed", "Enrollment root cannot be a symbolic link")
    if not raw.exists() or not raw.is_dir():
        raise MemoryServiceError("validation_failed", f"Enrollment root must be an existing directory: {raw}")

    resolved = raw.resolve()
    home = Path.home().resolve()
    if resolved == resolved.anchor or str(resolved) == resolved.anchor or resolved.parent == resolved:
        raise MemoryServiceError("validation_failed", "Enrollment root cannot be a filesystem root")
    if resolved == home:
        raise MemoryServiceError("validation_failed", "Enrollment root cannot be the user home directory")

    # Check symlink/reparse ancestors up to filesystem root
    for ancestor in [raw, *raw.parents]:
        if ancestor.is_symlink():
            raise MemoryServiceError("validation_failed", f"Enrollment root contains symlink ancestor: {ancestor}")

    for other in existing_roots or []:
        other_res = other.resolve()
        if resolved == other_res or resolved.is_relative_to(other_res) or other_res.is_relative_to(resolved):
            raise MemoryServiceError(
                "validation_failed",
                f"Enrollment root '{resolved}' overlaps existing registered root '{other_res}'",
            )
    return resolved


@dataclass(frozen=True)
class TransportConfig:
    kind: str = "ssh_bridge"  # "ssh_bridge" | "http_local"
    host_alias: str = ""
    profile: str = ""
    remote_python: str = "/home/mrelectron/Projects/ai-memory/.venv/bin/python"
    remote_bridge: str = "/home/mrelectron/.local/share/ai-memory/current/scripts/sync_bridge.py"
    http_url: str = "http://127.0.0.1:8765"
    token_file: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "host_alias": self.host_alias,
            "profile": self.profile,
            "remote_python": self.remote_python,
            "remote_bridge": self.remote_bridge,
            "http_url": self.http_url,
            "token_file": self.token_file,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "TransportConfig":
        return cls(
            kind=str(raw.get("kind") or "ssh_bridge"),
            host_alias=str(raw.get("host_alias") or ""),
            profile=str(raw.get("profile") or ""),
            remote_python=str(raw.get("remote_python") or "/home/mrelectron/Projects/ai-memory/.venv/bin/python"),
            remote_bridge=str(raw.get("remote_bridge") or "/home/mrelectron/.local/share/ai-memory/current/scripts/sync_bridge.py"),
            http_url=str(raw.get("http_url") or "http://127.0.0.1:8765"),
            token_file=str(raw.get("token_file") or ""),
        )


@dataclass(frozen=True)
class DomainConfig:
    domain_id: str
    root: str
    scope_id: str
    project_id: str | None = None
    direction: str = "upload"
    extensions: tuple[str, ...] = DEFAULT_EXTENSIONS
    auto_sync: bool = True
    deletion_policy: str = "report_only"
    enabled: bool = True
    policy_generation: int = 1
    max_file_bytes: int = 25 * 1024 * 1024

    def to_dict(self) -> dict[str, Any]:
        return {
            "domain_id": self.domain_id,
            "root": self.root,
            "scope_id": self.scope_id,
            "project_id": self.project_id,
            "direction": self.direction,
            "extensions": list(self.extensions),
            "auto_sync": self.auto_sync,
            "deletion_policy": self.deletion_policy,
            "enabled": self.enabled,
            "policy_generation": self.policy_generation,
            "max_file_bytes": self.max_file_bytes,
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "DomainConfig":
        return cls(
            domain_id=str(raw["domain_id"]),
            root=str(raw["root"]),
            scope_id=str(raw["scope_id"]),
            project_id=raw.get("project_id"),
            direction=str(raw.get("direction") or "upload"),
            extensions=tuple(str(e).lower() for e in (raw.get("extensions") or DEFAULT_EXTENSIONS)),
            auto_sync=bool(raw.get("auto_sync", True)),
            deletion_policy=str(raw.get("deletion_policy") or "report_only"),
            enabled=bool(raw.get("enabled", True)),
            policy_generation=int(raw.get("policy_generation") or 1),
            max_file_bytes=int(raw.get("max_file_bytes") or 25 * 1024 * 1024),
        )


@dataclass
class ClientSyncConfig:
    schema_version: int = 2
    device_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    transport: TransportConfig = field(default_factory=TransportConfig)
    domains: list[DomainConfig] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "device_id": self.device_id,
            "transport": self.transport.to_dict(),
            "domains": [d.to_dict() for d in self.domains],
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ClientSyncConfig":
        return cls(
            schema_version=int(raw.get("schema_version") or 2),
            device_id=str(raw.get("device_id") or str(uuid.uuid4())),
            transport=TransportConfig.from_dict(raw.get("transport") or {}),
            domains=[DomainConfig.from_dict(d) for d in (raw.get("domains") or [])],
        )


def config_path(state_root: Path | None = None) -> Path:
    root = state_root or default_state_root()
    return root / "config.json"


def load_client_config(state_root: Path | None = None) -> ClientSyncConfig:
    path = config_path(state_root)
    if not path.is_file():
        return ClientSyncConfig()
    return ClientSyncConfig.from_dict(json.loads(path.read_text(encoding="utf-8")))


def save_client_config(cfg: ClientSyncConfig, state_root: Path | None = None) -> Path:
    root = state_root or default_state_root()
    root.mkdir(parents=True, exist_ok=True)
    if os.name != "nt":
        try:
            os.chmod(root, 0o700)
        except OSError:
            pass
    path = root / "config.json"
    atomic_write_json(path, cfg.to_dict())
    if os.name != "nt":
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    return path
