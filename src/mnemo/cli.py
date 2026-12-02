"""Unified `mnemo` CLI for server hosting, Git sync, Hybrid RAG search, hooks, and 4-tool MCP."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import urllib.error
import urllib.request

from .auth import AuthStore
from .config import VALID_SCOPES, ClientConfig, ServerConfig, normalize_scope
from .embedder import DeterministicHashEmbedder, FastEmbedder
from .git_sync import sync_scope_repo
from .hooks import append_memory_note, capture_jsonl_transcript
from .mcp_server import MnemoMCPDispatcher, serve_mcp_stdio
from .migrate_v1 import migrate_v1_to_v2
from .server import MnemoApplication, init_server_home, make_http_server


def _load_host_token(profile: str) -> str:
    for d in (Path.home() / ".config/mnemo/clients", Path.home() / ".config/ai-memory/clients"):
        cand = d / f"{profile}.token"
        if cand.is_file():
            return cand.read_text(encoding="utf-8").strip()
    raise FileNotFoundError(f"Token file not found for profile '{profile}'")


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="mnemo", description="Mnemo v2 — Git-Synced Markdown + Hybrid RAG + MCP")
    p.add_argument("--data-root", type=Path, default=None, help="Server MNEMO_HOME override")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("init-server", help="Initialize bare Git repos, post-receive hooks, and vault layout")

    p_tok = sub.add_parser("create-token", help="Create a scoped bearer token on the server")
    p_tok.add_argument("--label", required=True)
    p_tok.add_argument("--scopes", required=True, help="Comma-separated scopes (personal,work,shared or *)")

    p_serve = sub.add_parser("serve", help="Run the loopback Hybrid RAG server")
    p_serve.add_argument("--host", default=None)
    p_serve.add_argument("--port", type=int, default=None)
    p_serve.add_argument("--hash-embedder", action="store_true", help="Use deterministic hash embedder (offline test mode)")

    p_idx = sub.add_parser("index", help="Run incremental Hybrid RAG indexing on the server vault")
    p_idx.add_argument("--scopes", default=None)
    p_idx.add_argument("--hash-embedder", action="store_true")

    p_mig = sub.add_parser("migrate-v1", help="Migrate legacy AI-Memory v1 vault & tokens into Mnemo v2")
    p_mig.add_argument("--v1-root", type=Path, required=True)

    p_rpc = sub.add_parser("host-rpc", help="Internal SSH-invoked loopback proxy (reads token on host)")
    p_rpc.add_argument("--endpoint", required=True)
    p_rpc.add_argument("--port", type=int, default=8765)
    p_rpc.add_argument("--profile", default="owner")

    p_ic = sub.add_parser("init-client", help="Configure local client ~/Documents/Mnemo and clone scope repos")
    p_ic.add_argument("--ssh-host", required=True, help="SSH alias of Mnemo host (e.g. ghostshell)")
    p_ic.add_argument("--local-root", type=Path, default=None)
    p_ic.add_argument("--remote-root", default="~/mnemo")
    p_ic.add_argument("--remote-python", default="~/Projects/ai-memory/.venv/bin/python")
    p_ic.add_argument("--remote-port", type=int, default=8765)
    p_ic.add_argument("--profile", default="owner")
    p_ic.add_argument("--scopes", default="personal,work,shared")

    p_sync = sub.add_parser("sync", help="One-shot Git sync of ~/Documents/Mnemo (and optional external folder)")
    p_sync.add_argument("--source-path", default=None)
    p_sync.add_argument("--domain", default=None)
    p_sync.add_argument("--scope", default=None)

    p_search = sub.add_parser("search", help="Run Hybrid Vector + BM25 search via configured Mnemo server")
    p_search.add_argument("query")
    p_search.add_argument("--scope", default=None)
    p_search.add_argument("--domain", default=None)
    p_search.add_argument("--top-k", type=int, default=6)

    p_rem = sub.add_parser("remember", help="Append a memory note locally and push to Mnemo server")
    p_rem.add_argument("note")
    p_rem.add_argument("--domain", default="general")
    p_rem.add_argument("--scope", default=None)
    p_rem.add_argument("--kind", default="note")
    p_rem.add_argument("--title", default=None)

    p_cap = sub.add_parser("capture-transcript", help="Scrub secrets from a JSONL transcript and sync to Mnemo")
    p_cap.add_argument("jsonl_path", type=Path)
    p_cap.add_argument("--scope", default="personal")
    p_cap.add_argument("--domain", default="_sessions")
    p_cap.add_argument("--label", default=None)
    p_cap.add_argument("--no-sync", action="store_true")

    sub.add_parser("mcp", help="Run local 4-tool stdio MCP server")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    if args.command == "init-server":
        cfg = ServerConfig.from_env(args.data_root)
        print(json.dumps(init_server_home(cfg), indent=2))
        return 0

    if args.command == "create-token":
        cfg = ServerConfig.from_env(args.data_root)
        init_server_home(cfg)
        scopes = [s.strip() for s in args.scopes.split(",") if s.strip()]
        principal, token = AuthStore(cfg.credentials_path).create_token(label=args.label, scopes=scopes)
        print(json.dumps({"label": principal.label, "allowed_scopes": list(principal.allowed_scopes), "bearer_token": token}, indent=2))
        return 0

    if args.command == "index":
        cfg = ServerConfig.from_env(args.data_root)
        emb = DeterministicHashEmbedder(cfg.embed_dim) if args.hash_embedder else FastEmbedder(cfg.embed_model, cfg.embed_dim)
        app = MnemoApplication(config=cfg, embedder=emb)
        try:
            scopes = [s.strip() for s in args.scopes.split(",") if s.strip()] if args.scopes else list(VALID_SCOPES)
            print(json.dumps(app.index_scopes(scopes), indent=2))
        finally:
            app.close()
        return 0

    if args.command == "migrate-v1":
        cfg = ServerConfig.from_env(args.data_root)
        print(json.dumps(migrate_v1_to_v2(v1_data_root=args.v1_root, v2_config=cfg), indent=2))
        return 0

    if args.command == "serve":
        base = ServerConfig.from_env(args.data_root)
        cfg = ServerConfig(
            data_root=base.data_root,
            host=args.host or base.host,
            port=args.port if args.port is not None else base.port,
            embed_model=base.embed_model,
            embed_dim=base.embed_dim,
        )
        emb = DeterministicHashEmbedder(cfg.embed_dim) if args.hash_embedder else FastEmbedder(cfg.embed_model, cfg.embed_dim)
        app = MnemoApplication(config=cfg, embedder=emb)
        srv = make_http_server(app)
        print(f"mnemo v2 listening on http://{cfg.host}:{cfg.port} (data_root={cfg.data_root})", file=sys.stderr)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            srv.server_close()
            app.close()
        return 0

    if args.command == "host-rpc":
        token = _load_host_token(args.profile)
        raw_in = sys.stdin.read().encode("utf-8")
        req = urllib.request.Request(
            f"http://127.0.0.1:{args.port}{args.endpoint}",
            data=raw_in,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                sys.stdout.write(resp.read().decode("utf-8"))
                return 0
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace")
            sys.stdout.write(err_body or json.dumps({"ok": False, "error": f"HTTP {exc.code}"}))
            return 0

    if args.command == "init-client":
        scopes = tuple(normalize_scope(s) for s in args.scopes.split(",") if s.strip())
        local_root = (args.local_root or (Path.home() / "Documents" / "Mnemo")).expanduser().resolve()
        ccfg = ClientConfig(
            local_root=local_root,
            ssh_host=args.ssh_host,
            remote_data_root=args.remote_root,
            remote_python=args.remote_python,
            remote_port=args.remote_port,
            profile=args.profile,
            default_scope=scopes[0] if scopes else "personal",
            scopes=scopes,
        )
        saved = ccfg.save()
        synced = [sync_scope_repo(ccfg, sc) for sc in scopes]
        print(json.dumps({"config_path": str(saved), "local_root": str(local_root), "synced": synced}, indent=2))
        return 0

    if args.command == "sync":
        ccfg = ClientConfig.load()
        disp = MnemoMCPDispatcher(ccfg)
        print(
            json.dumps(
                disp.call_tool(
                    "mnemo_sync",
                    {"source_path": args.source_path, "domain": args.domain, "scope": args.scope},
                ),
                indent=2,
            )
        )
        return 0

    if args.command == "search":
        ccfg = ClientConfig.load()
        disp = MnemoMCPDispatcher(ccfg)
        print(
            json.dumps(
                disp.call_tool(
                    "mnemo_search",
                    {"query": args.query, "scope": args.scope, "domain": args.domain, "top_k": args.top_k},
                ),
                indent=2,
            )
        )
        return 0

    if args.command == "remember":
        ccfg = ClientConfig.load()
        disp = MnemoMCPDispatcher(ccfg)
        print(
            json.dumps(
                disp.call_tool(
                    "mnemo_remember",
                    {
                        "note": args.note,
                        "domain": args.domain,
                        "scope": args.scope,
                        "kind": args.kind,
                        "title": args.title,
                    },
                ),
                indent=2,
            )
        )
        return 0

    if args.command == "capture-transcript":
        ccfg = ClientConfig.load()
        out = capture_jsonl_transcript(
            args.jsonl_path,
            local_root=ccfg.local_root,
            scope=args.scope,
            domain=args.domain,
            session_label=args.label,
        )
        sync_res = sync_scope_repo(ccfg, args.scope) if (out and not args.no_sync) else None
        print(json.dumps({"captured_path": str(out) if out else None, "sync": sync_res}, indent=2))
        return 0

    if args.command == "mcp":
        ccfg = ClientConfig.load()
        serve_mcp_stdio(MnemoMCPDispatcher(ccfg))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
