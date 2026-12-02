"""Safe migration utility from legacy AI-Memory v1 (`memory-home`) into Mnemo v2 Git repos & vault."""

from __future__ import annotations

import json
from pathlib import Path
import shutil
import subprocess
from typing import Any

from .auth import AuthStore
from .chunker import INDEXABLE_EXTS
from .config import ServerConfig
from .server import init_server_home

_SKIP_V1_FILES = frozenset({"INDEX.md", "TASKS.md", "TODAY.md", "SUMMARY.md", "START-HERE.md"})
_V1_FOLDER_TO_SCOPE = {
    "Shared": "shared",
    "Work": "work",
    "Personal": "personal",
}


def migrate_v1_to_v2(*, v1_data_root: Path, v2_config: ServerConfig) -> dict[str, Any]:
    """
    Copy non-generated v1 Markdown notes & existing client token hashes into Mnemo v2,
    commit each scope into its bare Git repo (`repos/<scope>.git`), and materialize `vault/<scope>/`.
    Never modifies or deletes `v1_data_root`.
    """
    v1_root = v1_data_root.expanduser().resolve()
    init_server_home(v2_config)

    migrated_counts = {"shared": 0, "work": 0, "personal": 0}
    v1_vault = v1_root / "vault"

    if v1_vault.is_dir():
        # Migrate PROFILE.md into personal/PROFILE.md if non-empty
        profile = v1_vault / "PROFILE.md"
        if profile.is_file():
            dst = v2_config.vault_dir / "personal" / "PROFILE.md"
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(profile, dst)
            migrated_counts["personal"] += 1

        for folder_name, scope in _V1_FOLDER_TO_SCOPE.items():
            src_area = v1_vault / folder_name
            if not src_area.is_dir():
                continue
            for item in sorted(src_area.rglob("*")):
                if item.is_symlink() or not item.is_file():
                    continue
                rel = item.relative_to(src_area)
                if any(p.startswith(".") or p == "Trash" for p in rel.parts):
                    continue
                if item.name in _SKIP_V1_FILES or item.suffix.lower() not in INDEXABLE_EXTS:
                    continue
                dst = v2_config.vault_dir / scope / "v1-migrated" / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(item, dst)
                migrated_counts[scope] += 1

    # Migrate existing v1 client token SHA-256 hashes so existing host `~/.config/ai-memory/clients/*.token` keep working!
    tokens_migrated = 0
    v1_creds = v1_root / "config" / "credentials.json"
    if v1_creds.is_file():
        auth = AuthStore(v2_config.credentials_path)
        raw = json.loads(v1_creds.read_text(encoding="utf-8"))
        for entry in raw.get("clients", []):
            if entry.get("revoked") or not entry.get("token_sha256"):
                continue
            auth.register_existing_hash(
                label=str(entry.get("label", "migrated")),
                token_sha256=str(entry["token_sha256"]),
                scopes=list(entry.get("allowed_scopes") or ["shared"]),
            )
            tokens_migrated += 1

    # Commit migrated files in each scope's bare Git repo so clients can `git clone` / `git pull` immediately
    import tempfile

    committed_scopes: list[str] = []
    for scope in ("personal", "work", "shared"):
        bare_dir = v2_config.repos_dir / f"{scope}.git"
        vault_scope = v2_config.vault_dir / scope
        if not any(vault_scope.rglob("*")):
            continue
        with tempfile.TemporaryDirectory(prefix=f"mnemo-mig-{scope}-") as tmp:
            work = Path(tmp) / "work"
            work.mkdir()
            subprocess.run(["git", "-C", str(work), "init", "-q", "-b", "main"], check=True)
            subprocess.run(["git", "-C", str(work), "config", "user.name", "Mnemo Migrator"], check=True)
            subprocess.run(["git", "-C", str(work), "config", "user.email", "mnemo@localhost"], check=True)
            subprocess.run(["git", "-C", str(work), "remote", "add", "origin", str(bare_dir)], check=True)
            has_remote = subprocess.run(
                ["git", "-C", str(work), "ls-remote", "--heads", "origin", "main"],
                capture_output=True,
                text=True,
                check=False,
            ).stdout.strip()
            if has_remote:
                subprocess.run(["git", "-C", str(work), "pull", "-q", "origin", "main"], check=True)
            shutil.copytree(vault_scope, work, dirs_exist_ok=True)
            subprocess.run(["git", "-C", str(work), "add", "-A"], check=True)
            if subprocess.run(["git", "-C", str(work), "diff", "--cached", "--name-only"], capture_output=True, text=True).stdout.strip():
                subprocess.run(["git", "-C", str(work), "commit", "-q", "-m", f"Migrate v1 {scope} records to Mnemo v2"], check=True)
                subprocess.run(["git", "-C", str(work), "push", "-q", "-u", "origin", "main"], check=True)
                committed_scopes.append(scope)

    return {
        "v1_data_root": str(v1_root),
        "v2_data_root": str(v2_config.data_root),
        "migrated_files_by_scope": migrated_counts,
        "tokens_migrated": tokens_migrated,
        "committed_scopes": committed_scopes,
    }
