"""End-to-end tests for Git-over-SSH/local bare repo sync, 4-tool MCP server, conflict safety, and secret scrubbing."""

from __future__ import annotations

import json
from pathlib import Path

from mnemo.config import ClientConfig, ServerConfig
from mnemo.embedder import DeterministicHashEmbedder
from mnemo.hooks import capture_jsonl_transcript, scrub_secrets
from mnemo.mcp_server import MnemoMCPDispatcher, handle_mcp_request
from mnemo.server import MnemoApplication


def _in_process_rpc(app: MnemoApplication, allowed_scopes: list[str]):
    def rpc(endpoint: str, payload: dict):
        if endpoint == "/v1/index":
            return app.index_scopes(payload.get("scopes"))
        if endpoint == "/v1/search":
            req_sc = payload.get("scope")
            eff = [s for s in allowed_scopes if s == req_sc] if req_sc else allowed_scopes
            return app.search(
                allowed_scopes=eff,
                query=payload["query"],
                domain=payload.get("domain"),
                top_k=payload.get("top_k", 6),
            )
        if endpoint == "/v1/read":
            return app.read_file(
                allowed_scopes=allowed_scopes,
                path=payload["path"],
                heading=payload.get("heading"),
                start_line=payload.get("start_line"),
                end_line=payload.get("end_line"),
                max_chars=payload.get("max_chars", 12_000),
            )
        raise ValueError(endpoint)

    return rpc


def test_four_tool_mcp_import_11_files_bidirectional_sync_and_conflict(tmp_path: Path):
    server_cfg = ServerConfig(data_root=tmp_path / "ghostshell-mnemo")
    app = MnemoApplication(config=server_cfg, embedder=DeterministicHashEmbedder())
    try:
        rpc = _in_process_rpc(app, ["personal", "work", "shared"])

        # Machine A & Machine B client configs pointing at the bare Git repos
        client_a = ClientConfig(
            local_root=tmp_path / "machine-a" / "Mnemo",
            ssh_host=None,
            remote_data_root=str(server_cfg.data_root),
            scopes=("personal", "work", "shared"),
        )
        client_b = ClientConfig(
            local_root=tmp_path / "machine-b" / "Mnemo",
            ssh_host=None,
            remote_data_root=str(server_cfg.data_root),
            scopes=("personal", "work", "shared"),
        )
        disp_a = MnemoMCPDispatcher(client_a, rpc_fn=rpc)
        disp_b = MnemoMCPDispatcher(client_b, rpc_fn=rpc)

        # 1. Verify MCP tools/list exposes ONLY the 4 clean tools
        tlist = handle_mcp_request(disp_a, {"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        tool_names = [t["name"] for t in tlist["result"]["tools"]]
        assert tool_names == ["mnemo_sync", "mnemo_search", "mnemo_read", "mnemo_remember"]

        # 2. Create 11 external blueprint Markdown files (reproducing the ops-control-plane workload) + a .env secret file
        ext_proj = tmp_path / "ops-control-plane" / "plan"
        ext_proj.mkdir(parents=True)
        for i in range(11):
            (ext_proj / f"0{i}-blueprint.md").write_text(
                f"# Blueprint {i}\n\n## Multi-Repo Graph {i}\nClean-room commit popping design {i}.\n",
                encoding="utf-8",
            )
        (ext_proj / ".env").write_text("SECRET_TOKEN=should_never_copy\n", encoding="utf-8")

        # ONE MCP call imports & syncs all 11 files into bare repo + vault + Hybrid RAG index!
        sync_resp = handle_mcp_request(
            disp_a,
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "mnemo_sync",
                    "arguments": {
                        "source_path": str(ext_proj),
                        "domain": "ops-control-plane",
                        "scope": "personal",
                    },
                },
            },
        )["result"]["structuredContent"]
        assert sync_resp["ok"] is True
        assert sync_resp["synced_scopes"][0]["changed_count"] == 11
        assert not list((server_cfg.vault_dir / "personal").rglob(".env"))

        # 3. Search via mnemo_search & read original text via mnemo_read
        s_resp = disp_a.call_tool(
            "mnemo_search", {"query": "Multi-Repo Graph commit popping", "domain": "ops-control-plane", "top_k": 3}
        )
        assert s_resp["count"] >= 1
        top_hit = s_resp["results"][0]
        assert top_hit["path"].startswith("personal/ops-control-plane/")

        r_resp = disp_a.call_tool("mnemo_read", {"path": top_hit["path"], "heading": "Multi-Repo Graph"})
        assert "Clean-room commit popping" in r_resp["content"]

        # 4. mnemo_remember appends decision, scrubs secrets, pushes, and becomes searchable on Machine B!
        rem_resp = disp_a.call_tool(
            "mnemo_remember",
            {
                "note": "Selected Go + SQLite for Ops Control Plane; sudo pass: SuperSecret123",
                "domain": "ops-control-plane",
                "scope": "personal",
                "kind": "decision",
                "title": "Runtime Stack",
            },
        )
        assert rem_resp["ok"] is True

        # Machine B pulls everything in ONE mnemo_sync() call!
        b_pull = disp_b.call_tool("mnemo_sync", {"scope": "personal"})
        assert b_pull["ok"] is True
        b_mem_file = client_b.local_root / "personal" / "ops-control-plane" / "memory.md"
        assert b_mem_file.is_file()
        b_text = b_mem_file.read_text(encoding="utf-8")
        assert "Go + SQLite" in b_text
        assert "SuperSecret123" not in b_text
        assert "[REDACTED]" in b_text

        # 5. Divergent concurrent edit on the exact same line preserves both edits without failing!
        (client_a.local_root / "personal" / "shared-line.md").write_text("Machine A version\n", encoding="utf-8")
        disp_a.call_tool("mnemo_sync", {"scope": "personal"})

        # Machine B edits a diverged file before pulling
        (client_b.local_root / "personal" / "shared-line.md").write_text("Machine B conflicting version\n", encoding="utf-8")
        b_conflict = disp_b.call_tool("mnemo_sync", {"scope": "personal"})
        assert b_conflict["ok"] is True
        assert len(b_conflict["synced_scopes"][0]["conflicts_preserved"]) == 1
    finally:
        app.close()


def test_secret_scrubbing_and_transcript_capture(tmp_path: Path):
    raw = "Token mnm_abcdefghijklmnopqrstuvwxyz1234567890 and sk-proj1234567890abcdefghijklmnop and password=MyPass99"
    scrubbed = scrub_secrets(raw)
    assert "mnm_" not in scrubbed
    assert "sk-proj" not in scrubbed
    assert "MyPass99" not in scrubbed

    jsonl = tmp_path / "chat.jsonl"
    jsonl.write_text(
        json.dumps({"role": "user", "content": "Deploy to ghostshell with password: HiddenPw123"}) + "\n"
        + json.dumps({"role": "assistant", "content": "Deployed cleanly."}) + "\n",
        encoding="utf-8",
    )
    out = capture_jsonl_transcript(jsonl, local_root=tmp_path / "Mnemo", scope="personal", session_label="deploy-chat")
    assert out is not None and out.is_file()
    txt = out.read_text(encoding="utf-8")
    assert "HiddenPw123" not in txt
    assert "Deployed cleanly." in txt
