"""Sync v2 crash recovery, client scanner/queue, end-to-end engine, and backup tests (T06, T10-T12, T14, T16, T17, T19)."""

from __future__ import annotations

import base64
import json
import os
import sqlite3
import subprocess
import sys
import tarfile
import threading
import uuid
from pathlib import Path

import pytest

from ai_memory.client_sync.config import ClientSyncConfig, DomainConfig, TransportConfig, validate_enrollment_root
from ai_memory.client_sync.engine import SyncEngine
from ai_memory.client_sync.queue import ClientQueue
from ai_memory.client_sync.scan import FileScanner
from ai_memory.client_sync.transport import HttpSyncTransport
from ai_memory.config import MemoryConfig
from ai_memory.core import MemoryCore
from ai_memory.errors import MemoryServiceError
from ai_memory.http_server import make_http_server
from ai_memory.ids import sha256_bytes
from ai_memory.sync_policy import SYNC_V2_OPERATIONS

REPO = Path(__file__).resolve().parents[1]


def _make_item(source_key: str, raw: bytes, *, expected_wv: int | None = None, op_id: str | None = None) -> dict:
    return {
        "operation_id": op_id or str(uuid.uuid4()),
        "source_key": source_key,
        "expected_write_version": expected_wv,
        "sha256": sha256_bytes(raw),
        "size_bytes": len(raw),
        "media_type": "text/markdown",
        "title": Path(source_key).stem,
        "project_id": None,
        "content_base64": base64.b64encode(raw).decode("ascii"),
    }


def test_t06_t14_crash_recovery_roll_forward_and_third_hash_quarantine(tmp_path: Path):
    cfg = MemoryConfig(
        data_root=tmp_path / "memory-home",
        repo_root=REPO,
        sync_v2_enabled=True,
        sync_v2_batch_enabled=True,
    )
    core1 = MemoryCore(cfg)
    cli, _ = core1.access.create_token(
        label="sync-dev", allowed_scopes=["personal"], allowed_operations=sorted(SYNC_V2_OPERATIONS)
    )
    dom, dev = str(uuid.uuid4()), str(uuid.uuid4())
    core1.sync_v2.domains.register_domain(domain_id=dom, scope_id="personal", device_id=dev, client_id=cli.client_id)

    # Crash right after prepared -> startup recovery rolls forward cleanly
    raw1 = b"# Crash Recovery 1\n\nSafe roll forward.\n"
    op1 = str(uuid.uuid4())
    with pytest.raises(RuntimeError, match="Simulated crash after prepared"):
        core1.sync_v2.apply(
            client=cli,
            payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_make_item("notes/c1.md", raw1, op_id=op1)]},
            fail_after_stage="prepared",
        )
    core1.close()

    # Restart MemoryCore -> automatic v2 recovery rolls forward and rebuilds index
    core2 = MemoryCore(cfg)
    rec1 = core2.index.find_document_by_domain_source_key("personal", dom, "notes/c1.md")
    assert rec1 is not None
    assert rec1["domain_id"] == dom
    assert rec1["write_version"] == 1
    assert not core2.sync_v2.journal.is_document_fenced(rec1["id"])

    # Now simulate crash after prepared on update, PLUS third-hash manual edit on disk -> quarantine as repair_required!
    raw2 = b"# Crash Recovery 2\n\nUpdate bytes.\n"
    with pytest.raises(RuntimeError, match="Simulated crash after prepared"):
        core2.sync_v2.apply(
            client=cli,
            payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_make_item("notes/c1.md", raw2, expected_wv=1)]},
            fail_after_stage="prepared",
        )
    # External third-hash edit on companion file before restart
    comp_path = Path(rec1["file_path"])
    manual_edit = comp_path.read_text(encoding="utf-8") + "\nManual user edit!\n"
    comp_path.write_text(manual_edit, encoding="utf-8")
    core2.close()

    core3 = MemoryCore(cfg)
    try:
        # Manual edit preserved, document fenced as repair_required, read_document blocked (T14)
        assert "Manual user edit!" in comp_path.read_text(encoding="utf-8")
        assert core3.sync_v2.journal.is_document_fenced(rec1["id"])
        owner, _ = core3.access.create_token(label="owner", allowed_scopes=["*"])
        ctx = core3.dispatch(client=owner, operation="open_context", payload={"purpose": "check"})["data"]["context_id"]
        rd = core3.dispatch(client=owner, operation="read_document", context_id=ctx, payload={"document_id": rec1["id"]})
        assert not rd["ok"]
        assert rd["error"]["code"] == "repair_required"
    finally:
        core3.close()


def test_t10_t11_scanner_guards_symlinks_missing_root_and_selected_scan(tmp_path: Path):
    domain_dir = tmp_path / "career-agent"
    domain_dir.mkdir()
    (domain_dir / "state").mkdir()
    (domain_dir / "state" / "cell_state.md").write_text("# Cell\n\nDurable fact.\n", encoding="utf-8")
    (domain_dir / "state" / "hidden_state.md").write_text("# Hidden\n\nCurrent phase.\n", encoding="utf-8")

    # Reject home root & overlapping roots
    with pytest.raises(MemoryServiceError):
        validate_enrollment_root(Path.home())
    with pytest.raises(MemoryServiceError):
        validate_enrollment_root(domain_dir / "state", existing_roots=[domain_dir])

    # Symlink skipped/rejected safely
    outside = tmp_path / "outside.md"
    outside.write_text("SECRET_OUTSIDE", encoding="utf-8")
    sym = domain_dir / "state" / "link.md"
    try:
        sym.symlink_to(outside)
    except (OSError, NotImplementedError):
        sym = None

    dom = DomainConfig(domain_id=str(uuid.uuid4()), root=str(domain_dir), scope_id="personal")
    scanner = FileScanner()

    # Selected scan only sees selected_keys and sets selected_only=True (T11)
    sel = scanner.scan(dom, selected_keys=["state/cell_state.md"])
    assert sel.root_available is True
    assert sel.selected_only is True
    assert sel.seen_keys == ["state/cell_state.md"]
    assert len(sel.changed_snapshots) == 1

    # Full scan skips symlink if created
    full = scanner.scan(dom)
    assert full.root_available is True
    assert "state/link.md" not in full.seen_keys
    assert set(full.seen_keys) == {"state/cell_state.md", "state/hidden_state.md"}

    # Missing/unmounted root returns root_available=False (never 0-file delete)
    missing_dom = DomainConfig(domain_id=str(uuid.uuid4()), root=str(tmp_path / "unmounted-share"), scope_id="personal")
    miss = scanner.scan(missing_dom)
    assert miss.root_available is False
    assert miss.scan_complete is False


def test_t12_t16_t17_end_to_end_http_sync_noop_inflight_recovery_and_lock(tmp_path: Path):
    cfg = MemoryConfig(
        data_root=tmp_path / "server-home",
        repo_root=REPO,
        sync_v2_enabled=True,
        sync_v2_batch_enabled=True,
    )
    core = MemoryCore(cfg)
    cli, tok = core.access.create_token(
        label="win-personal",
        allowed_scopes=["personal"],
        can_write=True,
        allowed_operations=sorted(SYNC_V2_OPERATIONS),
    )
    dom_id = str(uuid.uuid4())
    dev_id = str(uuid.uuid4())
    core.sync_v2.domains.register_domain(domain_id=dom_id, scope_id="personal", device_id=dev_id, client_id=cli.client_id)

    server = make_http_server(core, host="127.0.0.1", port=0)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()

    local_dir = tmp_path / "my-domain"
    local_dir.mkdir()
    f1 = local_dir / "plan.md"
    f1.write_text("# Plan\n\nStep 1.\n", encoding="utf-8")

    state_root = tmp_path / "client-state"
    dom_cfg = DomainConfig(domain_id=dom_id, root=str(local_dir), scope_id="personal")
    cli_cfg = ClientSyncConfig(
        device_id=dev_id,
        transport=TransportConfig(kind="http_local", http_url=f"http://127.0.0.1:{port}"),
        domains=[dom_cfg],
    )
    queue = ClientQueue(state_root)
    transport = HttpSyncTransport(f"http://127.0.0.1:{port}", tok)

    try:
        engine = SyncEngine(config=cli_cfg, queue=queue, transport=transport)
        # 1. Initial upload sync
        r1 = engine.sync_once()
        assert r1["ok"] and r1["exit_code"] == 0
        assert r1["domains"][0]["committed"] == 1

        # 2. T16: No-op re-sync sends zero uploads
        r2 = engine.sync_once()
        assert r2["ok"] and r2["domains"][0]["committed"] == 0 and r2["domains"][0]["enqueued"] == 0

        # 3. T12: Simulate edit + crash after send (state='sending') + newer local edit while inflight
        f1.write_text("# Plan\n\nStep 2.\n", encoding="utf-8")
        snap2 = FileScanner().snapshot(dom_cfg, "plan.md")
        enq2 = queue.enqueue_snapshot(dom_cfg, snap2)
        assert enq2["action"] == "queued"
        claimed = queue.claim_due(dom_id)
        assert len(claimed) == 1
        op2 = claimed[0]
        # Send directly to server (simulating server committed, client crashed before saving receipt)
        transport.apply(
            {
                "version": 2,
                "device_id": dev_id,
                "domain_id": dom_id,
                "items": [
                    {
                        "operation_id": op2["operation_id"],
                        "source_key": "plan.md",
                        "expected_write_version": 1,
                        "sha256": snap2.sha256,
                        "size_bytes": snap2.size_bytes,
                        "media_type": "text/markdown",
                        "title": snap2.title,
                        "project_id": None,
                        "content_base64": base64.b64encode(snap2.raw_bytes).decode("ascii"),
                    }
                ],
            }
        )
        # While op2 is still 'sending', user edits file again -> must mark dirty=1 without altering op2!
        f1.write_text("# Plan\n\nStep 3.\n", encoding="utf-8")
        snap3 = FileScanner().snapshot(dom_cfg, "plan.md")
        enq3 = queue.enqueue_snapshot(dom_cfg, snap3)
        assert enq3["action"] == "deferred_inflight"

        # Next sync_once recovers op2 via /receipts (no duplicate!), then next cycle uploads Step 3 cleanly!
        r3 = engine.sync_once()
        assert r3["ok"]
        r4 = engine.sync_once()
        assert r4["ok"]
        final_doc = core.index.find_document_by_domain_source_key("personal", dom_id, "plan.md")
        assert final_doc is not None
        assert final_doc["write_version"] == 3
        assert final_doc["metadata"]["checksum_sha256"] == snap3.sha256

        # 4. T17: Single-sender lock blocks concurrent sender
        with queue.sender_lock(blocking=False) as got1:
            assert got1 is True
            other_q = ClientQueue(state_root)
            try:
                with other_q.sender_lock(blocking=False) as got2:
                    assert got2 is False
            finally:
                other_q.close()
    finally:
        transport.close()
        queue.close()
        server.shutdown()
        server.server_close()
        core.close()


@pytest.mark.skipif(os.name == "nt", reason="backup_memory.py uses POSIX fcntl")
def test_t19_backup_includes_consistent_v2_sync_journal(tmp_path: Path):
    cfg = MemoryConfig(
        data_root=tmp_path / "memory-home",
        repo_root=REPO,
        sync_v2_enabled=True,
        sync_v2_batch_enabled=True,
    )
    core = MemoryCore(cfg)
    cli, _ = core.access.create_token(
        label="bk", allowed_scopes=["personal"], allowed_operations=sorted(SYNC_V2_OPERATIONS)
    )
    dom, dev = str(uuid.uuid4()), str(uuid.uuid4())
    core.sync_v2.domains.register_domain(domain_id=dom, scope_id="personal", device_id=dev, client_id=cli.client_id)
    core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_make_item("notes/bk.md", b"# Backup\n\nOk.\n")]},
    )

    dest = tmp_path / "backups"
    proc = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "backup_memory.py"), "--data-root", str(cfg.data_root), "--destination", str(dest)],
        capture_output=True,
        text=True,
        check=True,
    )
    archive_path = Path(json.loads(proc.stdout)["backup"])
    with tarfile.open(archive_path, "r:gz") as tar:
        names = set(tar.getnames())
        assert "runtime/memory.sqlite3" in names
        assert "records/sync-journal.sqlite3" in names
        assert "records/sync-journal.sqlite3-wal" not in names
    core.close()
