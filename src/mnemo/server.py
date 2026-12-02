"""Mnemo v2 server: bare Git repo setup with post-receive hooks + loopback Hybrid RAG HTTP daemon."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import threading
from typing import Any

from . import __version__
from .auth import AuthStore
from .chunker import read_markdown_section
from .config import VALID_SCOPES, ServerConfig, normalize_scope
from .embedder import Embedder
from .indexer import VaultIndexer
from .store import HybridStore

MAX_REQ_BYTES = 2 * 1024 * 1024


def init_server_home(config: ServerConfig) -> dict[str, Any]:
    """Idempotently initialize bare Git repos, post-receive hooks, and live Obsidian checkouts."""
    for d in (config.data_root, config.repos_dir, config.vault_dir, config.config_dir, config.runtime_dir):
        d.mkdir(parents=True, mode=0o700, exist_ok=True)

    repos_created: list[str] = []
    for scope in VALID_SCOPES:
        bare_dir = config.repos_dir / f"{scope}.git"
        work_dir = config.vault_dir / scope
        work_dir.mkdir(parents=True, exist_ok=True)

        if not (bare_dir / "HEAD").exists():
            bare_dir.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "init", "--bare", "-q", str(bare_dir)], check=True)
            subprocess.run(["git", "--git-dir", str(bare_dir), "symbolic-ref", "HEAD", "refs/heads/main"], check=True)
            repos_created.append(str(bare_dir))

        hook_path = bare_dir / "hooks" / "post-receive"
        hook_script = (
            "#!/bin/sh\n"
            "set -e\n"
            f'mkdir -p "{work_dir}"\n'
            f'if git --git-dir="{bare_dir}" rev-parse --verify main >/dev/null 2>&1; then\n'
            f'  GIT_WORK_TREE="{work_dir}" git --git-dir="{bare_dir}" checkout -f main\n'
            "fi\n"
            f'curl -fsS -m 15 -X POST "http://{config.host}:{config.port}/v1/index-hook" '
            '-H "Content-Type: application/json" '
            f'-d \'{{"scopes":["{scope}"]}}\' >/dev/null 2>&1 || true\n'
        )
        hook_path.write_text(hook_script, encoding="utf-8")
        if os.name != "nt":
            os.chmod(hook_path, 0o755)

    return {
        "data_root": str(config.data_root),
        "repos_dir": str(config.repos_dir),
        "vault_dir": str(config.vault_dir),
        "repos_initialized": repos_created,
    }


def _ensure_within(root: Path, candidate: Path) -> Path:
    resolved_root = root.resolve()
    resolved_cand = candidate.resolve()
    if not resolved_cand.is_relative_to(resolved_root):
        raise ValueError("Path escapes vault scope directory")
    return resolved_cand


class MnemoApplication:
    """In-process application state shared by the HTTP daemon and direct tests."""

    def __init__(self, *, config: ServerConfig, embedder: Embedder) -> None:
        self.config = config
        init_server_home(config)
        self.auth = AuthStore(config.credentials_path)
        self.store = HybridStore(config.db_path)
        self.embedder = embedder
        self.indexer = VaultIndexer(config=config, store=self.store, embedder=self.embedder)
        self._index_lock = threading.Lock()
        # Reconcile any existing vault files on startup
        self.index_scopes(list(VALID_SCOPES))

    def close(self) -> None:
        self.store.close()

    def index_scopes(self, scopes: list[str] | None = None) -> dict[str, Any]:
        with self._index_lock:
            return self.indexer.index_scopes(scopes)

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "mnemo",
            "version": __version__,
            "embed_model": self.embedder.model_name,
            "stats": self.store.stats(),
        }

    def search(
        self,
        *,
        allowed_scopes: list[str],
        query: str,
        domain: str | None = None,
        top_k: int = 6,
    ) -> dict[str, Any]:
        clean_q = (query or "").strip()
        if not clean_q:
            raise ValueError("query must be non-empty")
        if not allowed_scopes:
            return {"query": clean_q, "results": [], "count": 0}
        q_vec = self.embedder.embed_query(clean_q)
        hits = self.store.search_hybrid(
            query=clean_q,
            query_vector=q_vec,
            scopes=allowed_scopes,
            domain_prefix=domain,
            top_k=top_k,
        )
        return {"query": clean_q, "scopes": allowed_scopes, "count": len(hits), "results": hits}

    def read_file(
        self,
        *,
        allowed_scopes: list[str],
        path: str,
        heading: str | None = None,
        start_line: int | None = None,
        end_line: int | None = None,
        max_chars: int = 12_000,
    ) -> dict[str, Any]:
        clean = (path or "").strip().lstrip("/")
        if not clean or "/" not in clean or "\\" in clean or ".." in Path(clean).parts:
            raise ValueError("path must be '<scope>/<relative_path>' (e.g. 'personal/ops-control-plane/memory.md')")
        scope_part, rel_part = clean.split("/", 1)
        scope = normalize_scope(scope_part)
        if scope not in allowed_scopes:
            raise FileNotFoundError("File not found or unavailable")

        scope_root = self.config.vault_dir / scope
        target = _ensure_within(scope_root, scope_root / rel_part)
        if target.is_symlink() or not target.is_file():
            raise FileNotFoundError("File not found or unavailable")

        max_chars = max(256, min(int(max_chars), 100_000))
        raw_text = target.read_text(encoding="utf-8", errors="replace")

        if start_line is not None or end_line is not None:
            lines = raw_text.splitlines()
            s = max(1, int(start_line or 1))
            e = min(len(lines), int(end_line or len(lines)))
            excerpt = "\n".join(lines[s - 1 : e])
            sliced = excerpt[:max_chars]
            return {
                "path": f"{scope}/{rel_part}",
                "start_line": s,
                "end_line": e,
                "truncated": len(excerpt) > max_chars,
                "content": sliced,
            }

        sec = read_markdown_section(raw_text, heading=heading, max_chars=max_chars)
        return {"path": f"{scope}/{rel_part}", **sec}


def make_http_server(app: MnemoApplication) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, status: int, body_obj: dict[str, Any]) -> None:
            raw = json.dumps(body_obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > MAX_REQ_BYTES:
                return {}
            parsed = json.loads(self.rfile.read(length).decode("utf-8"))
            return parsed if isinstance(parsed, dict) else {}

        def _bearer(self) -> str | None:
            hdr = self.headers.get("Authorization", "")
            parts = hdr.strip().split(" ", 1)
            return parts[1].strip() if len(parts) == 2 and parts[0].lower() == "bearer" else None

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send(HTTPStatus.OK, app.health())
                return
            self._send(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Not found"})

        def do_POST(self) -> None:
            try:
                body = self._read_json()
                if self.path == "/v1/index-hook":
                    if self.client_address[0] not in ("127.0.0.1", "::1"):
                        self._send(HTTPStatus.FORBIDDEN, {"ok": False, "error": "Loopback only"})
                        return
                    res = app.index_scopes(body.get("scopes"))
                    self._send(HTTPStatus.OK, {"ok": True, "data": res})
                    return

                principal = app.auth.authenticate(self._bearer())

                if self.path == "/v1/index":
                    scopes = principal.permitted_scopes(body.get("scopes"))
                    res = app.index_scopes(scopes)
                    self._send(HTTPStatus.OK, {"ok": True, "data": res})
                    return

                if self.path == "/v1/search":
                    scopes = principal.permitted_scopes(body.get("scope") or body.get("scopes"))
                    res = app.search(
                        allowed_scopes=scopes,
                        query=str(body.get("query") or ""),
                        domain=body.get("domain"),
                        top_k=int(body.get("top_k", 6)),
                    )
                    self._send(HTTPStatus.OK, {"ok": True, "data": res})
                    return

                if self.path == "/v1/read":
                    scopes = principal.permitted_scopes()
                    res = app.read_file(
                        allowed_scopes=scopes,
                        path=str(body.get("path") or ""),
                        heading=body.get("heading"),
                        start_line=body.get("start_line"),
                        end_line=body.get("end_line"),
                        max_chars=int(body.get("max_chars", 12_000)),
                    )
                    self._send(HTTPStatus.OK, {"ok": True, "data": res})
                    return

                self._send(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown endpoint"})
            except PermissionError as exc:
                self._send(HTTPStatus.UNAUTHORIZED, {"ok": False, "error": str(exc)})
            except FileNotFoundError as exc:
                self._send(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
            except ValueError as exc:
                self._send(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            except Exception as exc:
                self._send(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": f"Server error ({type(exc).__name__})"})

    return ThreadingHTTPServer((app.config.host, app.config.port), Handler)
