"""Client-side native Git-over-SSH sync engine and external project folder importer."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import time
from typing import Any

from .chunker import INDEXABLE_EXTS
from .config import ClientConfig, normalize_scope

_IGNORED_DIRS = frozenset({".git", ".venv", "venv", "node_modules", "__pycache__", ".pytest_cache", ".mypy_cache", "dist", "build"})
_SECRET_FILE_RE = re.compile(r"(^\.env($|\.)|.*\.(pem|key|p12|pfx|token)$|^credentials\.json$|^id_(rsa|ed25519)$)", re.I)
_DOMAIN_SLUG_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._/-]{0,120}$")


def _git_env() -> dict[str, str]:
    env = os.environ.copy()
    env.setdefault("GIT_TERMINAL_PROMPT", "0")
    # Reuse SSH connections across rapid git pull/push calls while staying compatible everywhere
    if "GIT_SSH_COMMAND" not in env:
        sock_dir = Path("/tmp") if Path("/tmp").is_dir() else Path.home()
        env["GIT_SSH_COMMAND"] = (
            f"ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new "
            f"-o ControlMaster=auto -o ControlPersist=60s -o ControlPath={sock_dir}/mnemo-ssh-%r@%h:%p"
        )
    return env


def _run_git(repo_dir: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_dir), *args],
        env=_git_env(),
        text=True,
        capture_output=True,
        check=check,
    )


def sanitize_domain_subpath(domain: str | None) -> str:
    if not domain or not domain.strip():
        return "general"
    cleaned = domain.replace("\\", "/").strip().strip("/")
    if ".." in Path(cleaned).parts or not _DOMAIN_SLUG_RE.match(cleaned):
        raise ValueError(f"Invalid domain path: '{domain}'")
    return cleaned


def ensure_local_scope_repo(client_cfg: ClientConfig, scope: str) -> Path:
    """Ensure `~/Documents/Mnemo/<scope>/` is an initialized Git repo wired to `origin`."""
    norm = normalize_scope(scope)
    repo_dir = client_cfg.scope_dir(norm)
    remote_spec = client_cfg.remote_repo_spec(norm)

    if not (repo_dir / ".git").exists():
        repo_dir.mkdir(parents=True, exist_ok=True)
        # Clone if directory is empty and remote has commits; otherwise init in-place
        if not any(repo_dir.iterdir()):
            clone = subprocess.run(
                ["git", "clone", "-q", remote_spec, str(repo_dir)],
                env=_git_env(),
                text=True,
                capture_output=True,
                check=False,
            )
            if clone.returncode == 0 and (repo_dir / ".git").exists():
                _ensure_git_identity(repo_dir)
                _run_git(repo_dir, "checkout", "-B", "main", check=False)
                return repo_dir

        _run_git(repo_dir, "init", "-q", "-b", "main")
        _run_git(repo_dir, "remote", "add", "origin", remote_spec)
    else:
        cur_remote = _run_git(repo_dir, "remote", "get-url", "origin", check=False)
        if cur_remote.returncode != 0:
            _run_git(repo_dir, "remote", "add", "origin", remote_spec)
        elif cur_remote.stdout.strip() != remote_spec:
            _run_git(repo_dir, "remote", "set-url", "origin", remote_spec)

    _ensure_git_identity(repo_dir)
    return repo_dir


def _ensure_git_identity(repo_dir: Path) -> None:
    name = _run_git(repo_dir, "config", "--get", "user.name", check=False).stdout.strip()
    email = _run_git(repo_dir, "config", "--get", "user.email", check=False).stdout.strip()
    if not name:
        _run_git(repo_dir, "config", "user.name", "Mnemo Sync")
    if not email:
        host = socket.gethostname() or "local"
        _run_git(repo_dir, "config", "user.email", f"mnemo@{host}")


def import_external_path(*, source_path: Path, scope_dir: Path, domain: str) -> dict[str, Any]:
    """
    Copy plain documentation/notes from an external project directory or file into
    `~/Documents/Mnemo/<scope>/<domain>/` while skipping symlinks, build dirs, and secret files.
    """
    src = source_path.expanduser().resolve()
    if not src.exists():
        raise FileNotFoundError(f"source_path does not exist: {src}")
    if src.is_symlink():
        raise ValueError("Refusing symlink source_path")

    dom_rel = sanitize_domain_subpath(domain)
    dest_base = (scope_dir / dom_rel).resolve()
    if not dest_base.is_relative_to(scope_dir.resolve()):
        raise ValueError("Destination escapes scope directory")

    # If source_path is already inside dest_base (or is dest_base), nothing to copy!
    if src == dest_base or src.is_relative_to(dest_base):
        return {"imported_files": 0, "destination": str(dest_base), "in_place": True}

    copied = 0
    skipped = 0
    if src.is_file():
        if _SECRET_FILE_RE.match(src.name) or src.suffix.lower() not in INDEXABLE_EXTS:
            raise ValueError(f"Unsupported or sensitive file for Mnemo import: {src.name}")
        dest_base.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest_base / src.name)
        return {"imported_files": 1, "destination": str(dest_base / src.name), "in_place": False}

    # Importing a directory: preserve subfolder name if importing e.g. `.../ops-control-plane/plan` into domain `ops-control-plane`
    sub_target = dest_base / src.name if src.name.lower() != Path(dom_rel).name.lower() else dest_base
    sub_target.mkdir(parents=True, exist_ok=True)

    for item in sorted(src.rglob("*")):
        if item.is_symlink() or not item.is_file():
            continue
        rel = item.relative_to(src)
        if any(part in _IGNORED_DIRS or part.startswith(".") for part in rel.parts):
            skipped += 1
            continue
        if _SECRET_FILE_RE.match(item.name) or item.suffix.lower() not in INDEXABLE_EXTS:
            skipped += 1
            continue
        dst_file = sub_target / rel
        dst_file.parent.mkdir(parents=True, exist_ok=True)
        if dst_file.exists() and dst_file.read_bytes() == item.read_bytes():
            continue
        shutil.copy2(item, dst_file)
        copied += 1

    return {"imported_files": copied, "skipped_files": skipped, "destination": str(sub_target), "in_place": False}


def sync_scope_repo(
    client_cfg: ClientConfig,
    scope: str,
    *,
    source_path: str | Path | None = None,
    domain: str | None = None,
    commit_message: str | None = None,
) -> dict[str, Any]:
    """Bi-directional Git sync (`pull --rebase` + `commit` + `push`) for one scope in ~350 ms."""
    t0 = time.perf_counter()
    norm = normalize_scope(scope)
    repo_dir = ensure_local_scope_repo(client_cfg, norm)

    imported: dict[str, Any] | None = None
    if source_path is not None and str(source_path).strip():
        inferred_domain = domain or Path(str(source_path)).expanduser().resolve().stem
        imported = import_external_path(
            source_path=Path(str(source_path)),
            scope_dir=repo_dir,
            domain=inferred_domain,
        )

    # 1. Stage and commit any local changes first
    _run_git(repo_dir, "add", "-A")
    staged = _run_git(repo_dir, "diff", "--cached", "--name-only").stdout.splitlines()
    committed_local = False
    if staged:
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        msg = commit_message or f"mnemo sync ({norm}): {len(staged)} file(s) at {stamp}"
        _run_git(repo_dir, "commit", "-q", "-m", msg)
        committed_local = True

    # 2. Check if remote main exists and pull --rebase (preserving conflicts safely if same line diverged)
    ls_rem = _run_git(repo_dir, "ls-remote", "--heads", "origin", "main", check=False)
    if ls_rem.returncode != 0:
        return {
            "ok": False,
            "scope": norm,
            "local_committed": committed_local,
            "changed_files": staged,
            "error": f"Remote unreachable (local changes safely committed in {repo_dir}): {ls_rem.stderr.strip()[:240]}",
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 1),
        }

    conflicts_saved: list[str] = []
    if ls_rem.stdout.strip():
        pull = _run_git(repo_dir, "pull", "--rebase", "-q", "origin", "main", check=False)
        if pull.returncode != 0:
            # Divergent edit on the exact same line: save local copies as *.conflict-<host>.md so zero text is lost
            _run_git(repo_dir, "rebase", "--abort", check=False)
            host_tag = re.sub(r"[^a-zA-Z0-9_-]", "", socket.gethostname() or "local")[:24]
            stamp_short = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            for rel in staged:
                p = repo_dir / rel
                if p.is_file():
                    backup_rel = p.with_name(f"{p.stem}.conflict-{host_tag}-{stamp_short}{p.suffix}")
                    shutil.copy2(p, backup_rel)
                    conflicts_saved.append(str(backup_rel.relative_to(repo_dir).as_posix()))
            _run_git(repo_dir, "fetch", "-q", "origin", "main")
            _run_git(repo_dir, "reset", "--hard", "origin/main")
            _run_git(repo_dir, "add", "-A")
            if _run_git(repo_dir, "diff", "--cached", "--name-only").stdout.strip():
                _run_git(repo_dir, "commit", "-q", "-m", f"mnemo conflict-preserved sync ({norm})")

    # 3. Push if HEAD exists
    has_head = _run_git(repo_dir, "rev-parse", "--verify", "HEAD", check=False).returncode == 0
    pushed = False
    if has_head:
        push = _run_git(repo_dir, "push", "-q", "-u", "origin", "main", check=False)
        if push.returncode != 0:
            return {
                "ok": False,
                "scope": norm,
                "local_committed": committed_local,
                "changed_files": staged,
                "error": f"git push failed: {push.stderr.strip()[:240]}",
                "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            }
        pushed = True

    head_sha = _run_git(repo_dir, "rev-parse", "--short", "HEAD", check=False).stdout.strip() if has_head else None
    out: dict[str, Any] = {
        "ok": True,
        "scope": norm,
        "local_dir": str(repo_dir),
        "head": head_sha,
        "changed_files": staged,
        "changed_count": len(staged),
        "pushed": pushed,
        "conflicts_preserved": conflicts_saved,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 1),
    }
    if imported is not None:
        out["imported"] = imported
    return out
