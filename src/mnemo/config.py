"""Server and client configuration for Mnemo v2."""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any

VALID_SCOPES: tuple[str, ...] = ("personal", "work", "shared")
DEFAULT_EMBED_MODEL = "BAAI/bge-small-en-v1.5"
DEFAULT_EMBED_DIM = 384


def normalize_scope(scope: str) -> str:
    val = (scope or "").strip().lower()
    if val not in VALID_SCOPES:
        raise ValueError(f"Unsupported scope '{scope}'; expected one of {VALID_SCOPES}")
    return val


@dataclass(frozen=True)
class ServerConfig:
    data_root: Path
    host: str = "127.0.0.1"
    port: int = 8765
    embed_model: str = DEFAULT_EMBED_MODEL
    embed_dim: int = DEFAULT_EMBED_DIM

    @property
    def repos_dir(self) -> Path:
        return self.data_root / "repos"

    @property
    def vault_dir(self) -> Path:
        return self.data_root / "vault"

    @property
    def config_dir(self) -> Path:
        return self.data_root / "config"

    @property
    def runtime_dir(self) -> Path:
        return self.data_root / "runtime"

    @property
    def db_path(self) -> Path:
        return self.runtime_dir / "mnemo.sqlite3"

    @property
    def credentials_path(self) -> Path:
        return self.config_dir / "credentials.json"

    @classmethod
    def from_env(cls, data_root: str | Path | None = None) -> "ServerConfig":
        raw_root = data_root or os.environ.get("MNEMO_HOME") or os.environ.get("AI_MEMORY_HOME") or "~/mnemo"
        return cls(
            data_root=Path(raw_root).expanduser().resolve(),
            host=os.environ.get("MNEMO_HOST", "127.0.0.1"),
            port=int(os.environ.get("MNEMO_PORT", "8765")),
            embed_model=os.environ.get("MNEMO_EMBED_MODEL", DEFAULT_EMBED_MODEL),
            embed_dim=int(os.environ.get("MNEMO_EMBED_DIM", str(DEFAULT_EMBED_DIM))),
        )


@dataclass(frozen=True)
class ClientConfig:
    local_root: Path
    ssh_host: str | None = None
    remote_data_root: str = "~/mnemo"
    remote_python: str = "~/Projects/ai-memory/.venv/bin/python"
    remote_port: int = 8765
    profile: str = "owner"
    default_scope: str = "personal"
    scopes: tuple[str, ...] = VALID_SCOPES

    def scope_dir(self, scope: str) -> Path:
        return self.local_root / normalize_scope(scope)

    def remote_repo_spec(self, scope: str) -> str:
        norm = normalize_scope(scope)
        if not self.ssh_host:
            return str(Path(self.remote_data_root).expanduser() / "repos" / f"{norm}.git")
        base = self.remote_data_root.rstrip("/")
        if base.startswith("~/"):
            return f"{self.ssh_host}:{base[2:]}/repos/{norm}.git"
        return f"{self.ssh_host}:{base}/repos/{norm}.git"

    @classmethod
    def config_file_path(cls) -> Path:
        override = os.environ.get("MNEMO_CLIENT_CONFIG")
        if override:
            return Path(override).expanduser().resolve()
        return (Path.home() / ".config" / "mnemo" / "client.json").resolve()

    @classmethod
    def load(cls, config_path: Path | None = None) -> "ClientConfig":
        path = config_path or cls.config_file_path()
        raw: dict[str, Any] = {}
        if path.is_file():
            raw = json.loads(path.read_text(encoding="utf-8"))

        local_root = Path(
            os.environ.get("MNEMO_LOCAL_ROOT")
            or raw.get("local_root")
            or (Path.home() / "Documents" / "Mnemo")
        ).expanduser().resolve()
        ssh_host = os.environ.get("MNEMO_SSH_HOST") or raw.get("ssh_host")
        remote_data_root = str(os.environ.get("MNEMO_REMOTE_ROOT") or raw.get("remote_data_root") or "~/mnemo")
        remote_python = str(
            os.environ.get("MNEMO_REMOTE_PYTHON")
            or raw.get("remote_python")
            or "~/Projects/ai-memory/.venv/bin/python"
        )
        remote_port = int(os.environ.get("MNEMO_REMOTE_PORT") or raw.get("remote_port") or 8765)
        profile = str(os.environ.get("MNEMO_PROFILE") or raw.get("profile") or "owner")
        default_scope = normalize_scope(
            str(os.environ.get("MNEMO_DEFAULT_SCOPE") or raw.get("default_scope") or "personal")
        )
        raw_scopes = raw.get("scopes") or list(VALID_SCOPES)
        scopes = tuple(normalize_scope(s) for s in raw_scopes)
        return cls(
            local_root=local_root,
            ssh_host=ssh_host,
            remote_data_root=remote_data_root,
            remote_python=remote_python,
            remote_port=remote_port,
            profile=profile,
            default_scope=default_scope,
            scopes=scopes,
        )

    def save(self, config_path: Path | None = None) -> Path:
        path = config_path or self.config_file_path()
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        payload = {
            "local_root": str(self.local_root),
            "ssh_host": self.ssh_host,
            "remote_data_root": self.remote_data_root,
            "remote_python": self.remote_python,
            "remote_port": self.remote_port,
            "profile": self.profile,
            "default_scope": self.default_scope,
            "scopes": list(self.scopes),
        }
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        tmp.replace(path)
        return path
