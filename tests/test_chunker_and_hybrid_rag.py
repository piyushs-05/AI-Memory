"""Unit & integration tests for heading-aware chunking, Incremental SHA-256 embedding cache, and Hybrid RRF search."""

from __future__ import annotations

from pathlib import Path

from mnemo.chunker import chunk_markdown_text, read_markdown_section
from mnemo.config import ServerConfig
from mnemo.embedder import DeterministicHashEmbedder
from mnemo.server import MnemoApplication


class CountingEmbedder(DeterministicHashEmbedder):
    def __init__(self) -> None:
        super().__init__()
        self.embedded_calls = 0

    def embed_documents(self, texts: list[str]) -> list[list[float]]:
        self.embedded_calls += len(texts)
        return super().embed_documents(texts)


def test_plain_markdown_and_malformed_frontmatter_chunking():
    # Plain Markdown with ZERO frontmatter (reproduces ops-control-plane/plan/*.md)
    plain = (
        "# Ops Control Plane\n\n"
        "High-level clean-room overview.\n\n"
        "## Milestone 1\n\n"
        "Build deterministic state graph.\n\n"
        "### Security Boundary\n\n"
        "Strict mTLS between control nodes.\n"
    )
    chunks = chunk_markdown_text(scope="personal", rel_path="ops/00-overview.md", raw_text=plain)
    assert len(chunks) == 3
    assert "Ops Control Plane > Milestone 1 > Security Boundary" in chunks[2].heading_path
    assert chunks[0].start_line == 1
    assert "mTLS" in chunks[2].text

    # Malformed frontmatter never crashes or rejects upload
    broken = "---\n: [unclosed yaml\n---\n# Still Works\n\nBody text survives cleanly.\n"
    b_chunks = chunk_markdown_text(scope="personal", rel_path="broken.md", raw_text=broken)
    assert len(b_chunks) == 1
    assert "Body text survives cleanly." in b_chunks[0].text

    # Section reader isolates requested heading cleanly
    sec = read_markdown_section(plain, heading="Milestone 1")
    assert sec["heading_matched"] is True
    assert "Milestone 1" in sec["content"]
    assert "Security Boundary" in sec["content"]  # child ### heading included under ## Milestone 1


def test_incremental_embedding_cache_and_hybrid_rrf_scope_isolation(tmp_path: Path):
    cfg = ServerConfig(data_root=tmp_path / "mnemo-server")
    emb = CountingEmbedder()
    app = MnemoApplication(config=cfg, embedder=emb)
    try:
        doc_p = cfg.vault_dir / "personal" / "fitness-agent" / "plan.md"
        doc_p.parent.mkdir(parents=True, exist_ok=True)
        doc_p.write_text(
            "# Training Plan\n\n"
            "## Zone 2 Cardio\nTuesday 45m easy run.\n\n"
            "## Mobility & Knees\nDaily ankle and hip mobility routine after squats.\n",
            encoding="utf-8",
        )

        doc_w = cfg.vault_dir / "work" / "architecture.md"
        doc_w.parent.mkdir(parents=True, exist_ok=True)
        doc_w.write_text(
            "# Backend Architecture\n\n"
            "## Port Allocation\nInternal RPC listens on 127.0.0.1:8765.\n",
            encoding="utf-8",
        )

        r1 = app.index_scopes(["personal", "work"])
        assert r1["files_indexed"] == 2
        initial_embeds = emb.embedded_calls
        assert initial_embeds == 3

        # Re-indexing unchanged vault does ZERO work and ZERO embeddings
        r2 = app.index_scopes(["personal", "work"])
        assert r2["files_indexed"] == 0
        assert r2["files_unchanged"] == 2
        assert emb.embedded_calls == initial_embeds

        # Editing ONLY 1 section in plan.md reuses cached embedding for the unchanged section!
        doc_p.write_text(
            "# Training Plan\n\n"
            "## Zone 2 Cardio\nTuesday 45m easy run.\n\n"
            "## Mobility & Knees\nUpdated: added 10m foam rolling and goblet squats.\n",
            encoding="utf-8",
        )
        r3 = app.index_scopes(["personal"])
        assert r3["files_indexed"] == 1
        assert r3["chunks_reused_cached"] == 1
        assert r3["chunks_embedded_new"] == 1

        # Hybrid search finds exact port identifier in work scope
        w_res = app.search(allowed_scopes=["work"], query="8765 port")
        assert w_res["count"] >= 1
        assert w_res["results"][0]["path"] == "work/architecture.md"

        # Work-only caller NEVER sees personal fitness notes via search or read_file
        w_leak = app.search(allowed_scopes=["work"], query="goblet squats mobility")
        assert all(r["scope"] == "work" for r in w_leak["results"])
        assert "foam rolling" not in str(w_leak["results"])

        try:
            app.read_file(allowed_scopes=["work"], path="personal/fitness-agent/plan.md")
            assert False, "Expected FileNotFoundError for out-of-scope read"
        except FileNotFoundError:
            pass
    finally:
        app.close()


def test_http_server_endpoints_and_bearer_auth(tmp_path: Path):
    import json
    import threading
    import urllib.error
    import urllib.request
    from mnemo.server import make_http_server

    cfg = ServerConfig(data_root=tmp_path / "http-mnemo", host="127.0.0.1", port=0)
    app = MnemoApplication(config=cfg, embedder=DeterministicHashEmbedder())
    _, work_token = app.auth.create_token(label="work", scopes=["work"])
    (cfg.vault_dir / "work" / "runbook.md").write_text("# Runbook\n\nDeploy via git push.\n", encoding="utf-8")
    (cfg.vault_dir / "personal" / "diary.md").write_text("# Diary\n\nTOP_SECRET_PERSONAL\n", encoding="utf-8")

    httpd = make_http_server(app)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    try:
        # 1. /health
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health") as r:
            h = json.loads(r.read().decode())
            assert h["status"] == "ok"
            assert h["stats"]["sqlite_vec_enabled"] is True

        # 2. /v1/index-hook (loopback)
        req_idx = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/index-hook",
            data=b'{"scopes":["work","personal"]}',
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_idx) as r:
            assert json.loads(r.read().decode())["ok"] is True

        # 3. Missing token -> 401
        req_unauth = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/search",
            data=b'{"query":"Deploy"}',
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            urllib.request.urlopen(req_unauth)
            assert False, "Expected 401"
        except urllib.error.HTTPError as exc:
            assert exc.code == 401

        # 4. Authenticated search & read isolated to 'work'
        req_s = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/search",
            data=b'{"query":"Deploy git push"}',
            headers={"Authorization": f"Bearer {work_token}", "Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req_s) as r:
            s_out = json.loads(r.read().decode())
            assert s_out["ok"] is True
            assert s_out["data"]["results"][0]["path"] == "work/runbook.md"
            assert "TOP_SECRET_PERSONAL" not in json.dumps(s_out)
    finally:
        httpd.shutdown()
        httpd.server_close()
        app.close()
