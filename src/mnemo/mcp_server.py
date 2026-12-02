"""Local-first 4-Tool MCP Server (`mnemo_sync`, `mnemo_search`, `mnemo_read`, `mnemo_remember`).

Runs locally on the client workstation so file syncing happens directly on disk via native Git-over-SSH
in ~350 ms with ZERO file bytes passing through the LLM context window.
"""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys
from typing import Any, Callable

from . import __version__
from .chunker import read_markdown_section
from .config import VALID_SCOPES, ClientConfig, normalize_scope
from .git_sync import _git_env, sync_scope_repo
from .hooks import append_memory_note

MCP_PROTOCOL_VERSION = "2025-03-26"

SERVER_INSTRUCTIONS = (
    "Mnemo v2 — Persistent Cross-Agent Memory (Original Markdown + Hybrid RAG).\n"
    "- Use `mnemo_search(query)` first to find relevant context across projects and past sessions.\n"
    "- Use `mnemo_read(path, heading?)` to read full original Markdown sections when needed.\n"
    "- Use `mnemo_remember(note, domain, scope?)` to save quick durable decisions, states, or preferences.\n"
    "- Use `mnemo_sync(source_path?, domain?, scope?)` as a ONE-CALL trigger to sync local Markdown/project folders "
    "with the memory server via Git — NEVER base64-encode or paste file contents into tool arguments to sync files."
)

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "mnemo_sync",
        "description": "One-call Git sync between local ~/Documents/Mnemo and the remote memory server (~350ms, 0 file tokens). Optionally pass source_path to import an external folder/file (e.g. './plan' or '~/Documents/fitness-agent') into <scope>/<domain> and push immediately.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_path": {
                    "type": "string",
                    "description": "Optional local folder or file path on this machine to import and sync.",
                },
                "domain": {
                    "type": "string",
                    "description": "Target domain folder name when importing source_path (e.g. 'ops-control-plane', 'fitness-agent').",
                },
                "scope": {
                    "type": "string",
                    "enum": list(VALID_SCOPES),
                    "description": "Optional single scope to sync ('personal', 'work', or 'shared'). Omit to sync all configured scopes.",
                },
            },
        },
    },
    {
        "name": "mnemo_search",
        "description": "Hybrid Semantic Vector + BM25 Keyword search over all synced Markdown notes, plans, and session logs. Returns ranked chunks with exact file path, heading breadcrumb, and line numbers.",
        "inputSchema": {
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string", "description": "Natural-language question or exact keywords/identifiers."},
                "scope": {
                    "type": "string",
                    "enum": list(VALID_SCOPES),
                    "description": "Optional scope filter ('personal', 'work', 'shared'). Omit to search all permitted scopes.",
                },
                "domain": {
                    "type": "string",
                    "description": "Optional domain folder prefix filter (e.g. 'ops-control-plane' or 'fitness-agent').",
                },
                "top_k": {"type": "integer", "minimum": 1, "maximum": 20, "default": 6},
            },
        },
    },
    {
        "name": "mnemo_read",
        "description": "Read the untouched original Markdown file (or a specific `# Heading` section / line range) returned by mnemo_search.",
        "inputSchema": {
            "type": "object",
            "required": ["path"],
            "properties": {
                "path": {
                    "type": "string",
                    "description": "Scope-prefixed vault path from mnemo_search (e.g. 'personal/ops-control-plane/plan/00-overview.md').",
                },
                "heading": {"type": "string", "description": "Optional heading title to isolate a single section."},
                "start_line": {"type": "integer", "minimum": 1},
                "end_line": {"type": "integer", "minimum": 1},
                "max_chars": {"type": "integer", "minimum": 256, "maximum": 100000, "default": 12000},
            },
        },
    },
    {
        "name": "mnemo_remember",
        "description": "Save a concise durable decision, preference, current state, or session summary into ~/Documents/Mnemo/<scope>/<domain>/memory.md and automatically sync it to the memory server in one call.",
        "inputSchema": {
            "type": "object",
            "required": ["note"],
            "properties": {
                "note": {"type": "string", "description": "Markdown text to record (secrets are automatically scrubbed)."},
                "domain": {
                    "type": "string",
                    "default": "general",
                    "description": "Project or life domain (e.g. 'ops-control-plane', 'fitness-agent', 'career-agent').",
                },
                "scope": {"type": "string", "enum": list(VALID_SCOPES)},
                "kind": {
                    "type": "string",
                    "enum": ["decision", "state", "fact", "preference", "task", "summary", "note"],
                    "default": "note",
                },
                "title": {"type": "string", "description": "Optional short heading title for this entry."},
            },
        },
    },
]


def _ssh_rpc(client_cfg: ClientConfig, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Invoke a remote loopback endpoint on `ssh_host` using the host-stored profile token."""
    if not client_cfg.ssh_host:
        raise RuntimeError("No ssh_host configured in Mnemo ClientConfig")
    remote_cmd = (
        f"{client_cfg.remote_python} -m mnemo.cli host-rpc "
        f"--endpoint {endpoint} --port {client_cfg.remote_port} --profile {client_cfg.profile}"
    )
    proc = subprocess.run(
        ["ssh", *(_git_env()["GIT_SSH_COMMAND"].split()[1:]), client_cfg.ssh_host, remote_cmd],
        input=json.dumps(payload, ensure_ascii=False),
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"Remote Mnemo RPC failed: {(proc.stderr or proc.stdout).strip()[:240]}")
    resp = json.loads(proc.stdout)
    if not resp.get("ok"):
        raise RuntimeError(str(resp.get("error") or "Remote error"))
    return resp["data"]


class MnemoMCPDispatcher:
    """Executes the 4 Mnemo tools against local Git clones + remote (or injected in-process) Hybrid RAG."""

    def __init__(
        self,
        client_cfg: ClientConfig,
        *,
        rpc_fn: Callable[[str, dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        self.client_cfg = client_cfg
        self._rpc = rpc_fn or (lambda ep, body: _ssh_rpc(self.client_cfg, ep, body))

    def call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "mnemo_sync":
            source_path = args.get("source_path")
            domain = args.get("domain")
            req_scope = args.get("scope")
            if source_path and not req_scope:
                target_scopes = [self.client_cfg.default_scope]
            elif req_scope:
                target_scopes = [normalize_scope(str(req_scope))]
            else:
                target_scopes = [s for s in self.client_cfg.scopes]

            results = [
                sync_scope_repo(
                    self.client_cfg,
                    sc,
                    source_path=source_path if idx == 0 else None,
                    domain=domain if idx == 0 else None,
                )
                for idx, sc in enumerate(target_scopes)
            ]
            # Trigger remote index refresh explicitly as belt-and-suspenders alongside post-receive hook
            index_report = None
            if any(r.get("ok") and r.get("pushed") for r in results):
                try:
                    index_report = self._rpc("/v1/index", {"scopes": target_scopes})
                except Exception:
                    pass
            return {
                "ok": all(r.get("ok") for r in results),
                "synced_scopes": results,
                "remote_index": index_report,
            }

        if name == "mnemo_search":
            return self._rpc(
                "/v1/search",
                {
                    "query": str(args.get("query") or ""),
                    "scope": args.get("scope"),
                    "domain": args.get("domain"),
                    "top_k": int(args.get("top_k", 6)),
                },
            )

        if name == "mnemo_read":
            raw_path = str(args.get("path") or "").strip().lstrip("/")
            if "/" in raw_path and ".." not in Path(raw_path).parts and "\\" not in raw_path:
                scope_part, rel_part = raw_path.split("/", 1)
                if scope_part in VALID_SCOPES:
                    local_candidate = (self.client_cfg.scope_dir(scope_part) / rel_part).resolve()
                    if (
                        local_candidate.is_relative_to(self.client_cfg.scope_dir(scope_part).resolve())
                        and local_candidate.is_file()
                        and not local_candidate.is_symlink()
                    ):
                        raw_text = local_candidate.read_text(encoding="utf-8", errors="replace")
                        max_c = max(256, min(int(args.get("max_chars", 12_000)), 100_000))
                        s_line = args.get("start_line")
                        e_line = args.get("end_line")
                        if s_line is not None or e_line is not None:
                            lines = raw_text.splitlines()
                            s = max(1, int(s_line or 1))
                            e = min(len(lines), int(e_line or len(lines)))
                            excerpt = "\n".join(lines[s - 1 : e])
                            return {
                                "path": f"{scope_part}/{rel_part}",
                                "source": "local_clone",
                                "start_line": s,
                                "end_line": e,
                                "truncated": len(excerpt) > max_c,
                                "content": excerpt[:max_c],
                            }
                        sec = read_markdown_section(raw_text, heading=args.get("heading"), max_chars=max_c)
                        return {"path": f"{scope_part}/{rel_part}", "source": "local_clone", **sec}
            return self._rpc("/v1/read", dict(args))

        if name == "mnemo_remember":
            scope = normalize_scope(str(args.get("scope") or self.client_cfg.default_scope))
            domain = str(args.get("domain") or "general")
            written = append_memory_note(
                local_root=self.client_cfg.local_root,
                scope=scope,
                domain=domain,
                note=str(args.get("note") or ""),
                kind=str(args.get("kind") or "note"),
                title=args.get("title"),
            )
            sync_res = sync_scope_repo(
                self.client_cfg,
                scope,
                commit_message=f"mnemo remember ({domain}): {args.get('kind', 'note')}",
            )
            try:
                self._rpc("/v1/index", {"scopes": [scope]})
            except Exception:
                pass
            rel_vault = written.resolve().relative_to(self.client_cfg.local_root.resolve()).as_posix()
            return {"ok": True, "path": rel_vault, "sync": sync_res}

        raise ValueError(f"Unknown tool: {name}")


def handle_mcp_request(dispatcher: MnemoMCPDispatcher, request: dict[str, Any]) -> dict[str, Any] | None:
    req_id = request.get("id")
    method = request.get("method")
    params = request.get("params") or {}

    if method == "notifications/initialized":
        return None
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "mnemo", "version": __version__},
                "instructions": SERVER_INSTRUCTIONS,
            },
        }
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOL_DEFINITIONS}}
    if method == "tools/call":
        tool_name = str(params.get("name") or "")
        arguments = dict(params.get("arguments") or {})
        try:
            data = dispatcher.call_tool(tool_name, arguments)
            is_err = isinstance(data, dict) and data.get("ok") is False
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
                    "structuredContent": data,
                    "isError": is_err,
                },
            }
        except Exception as exc:
            err_obj = {"ok": False, "error": str(exc)}
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(err_obj, ensure_ascii=False)}],
                    "structuredContent": err_obj,
                    "isError": True,
                },
            }

    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def serve_mcp_stdio(dispatcher: MnemoMCPDispatcher) -> None:
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError as exc:
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}}) + "\n")
            sys.stdout.flush()
            continue
        resp = handle_mcp_request(dispatcher, req)
        if resp is not None:
            sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
            sys.stdout.flush()
