"""Tests for lossless migration from legacy AI-Memory v1 (`memory-home`) to Mnemo v2."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from mnemo.auth import AuthStore
from mnemo.config import ClientConfig, ServerConfig
from mnemo.embedder import DeterministicHashEmbedder
from mnemo.git_sync import sync_scope_repo
from mnemo.migrate_v1 import migrate_v1_to_v2
from mnemo.server import MnemoApplication


def test_migrate_v1_vault_and_credentials_to_v2(tmp_path: Path):
    v1_root = tmp_path / "memory-home"
    (v1_root / "vault" / "Shared" / "Knowledge").mkdir(parents=True)
    (v1_root / "vault" / "Personal" / "Memories").mkdir(parents=True)
    (v1_root / "config").mkdir(parents=True)

    (v1_root / "vault" / "PROFILE.md").write_text("# Profile\nSoftware engineer building Mnemo.\n", encoding="utf-8")
    (v1_root / "vault" / "TODAY.md").write_text("Generated noise", encoding="utf-8")
    (v1_root / "vault" / "Shared" / "INDEX.md").write_text("Generated index", encoding="utf-8")
    (v1_root / "vault" / "Shared" / "Knowledge" / "ghostshell--mem_123.md").write_text(
        "---\ntitle: Ghostshell Setup\n---\n# Ghostshell Setup\n\nRuns CachyOS on port 8765.\n",
        encoding="utf-8",
    )
    (v1_root / "vault" / "Personal" / "Memories" / "ops--mem_456.md").write_text(
        "# Ops Control Plane\n\nMilestone 1 clean-room architecture.\n",
        encoding="utf-8",
    )

    tok_plain = "aim_legacy_owner_token_1234567890"
    (v1_root / "config" / "credentials.json").write_text(
        json.dumps(
            {
                "version": "1",
                "clients": [
                    {
                        "label": "owner",
                        "token_sha256": hashlib.sha256(tok_plain.encode()).hexdigest(),
                        "allowed_scopes": ["*"],
                        "revoked": False,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    v2_cfg = ServerConfig(data_root=tmp_path / "mnemo-v2")
    report = migrate_v1_to_v2(v1_data_root=v1_root, v2_config=v2_cfg)
    assert report["migrated_files_by_scope"]["shared"] == 1
    assert report["migrated_files_by_scope"]["personal"] == 2  # PROFILE.md + ops--mem_456.md
    assert report["tokens_migrated"] == 1

    # Legacy token authenticates seamlessly in v2
    principal = AuthStore(v2_cfg.credentials_path).authenticate(tok_plain)
    assert principal.can_access("personal")

    # Fresh v2 client clones migrated records immediately and Hybrid RAG finds them
    app = MnemoApplication(config=v2_cfg, embedder=DeterministicHashEmbedder())
    try:
        hits = app.search(allowed_scopes=["personal", "shared"], query="Ops Control Plane clean-room")
        assert hits["count"] >= 1
        assert "ops--mem_456.md" in hits["results"][0]["path"]

        ccfg = ClientConfig(
            local_root=tmp_path / "client-clone",
            ssh_host=None,
            remote_data_root=str(v2_cfg.data_root),
            scopes=("personal", "shared"),
        )
        pulled = sync_scope_repo(ccfg, "personal")
        assert pulled["ok"] is True
        assert (ccfg.local_root / "personal" / "PROFILE.md").is_file()
    finally:
        app.close()
