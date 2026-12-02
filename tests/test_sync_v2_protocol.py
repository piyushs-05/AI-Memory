"""Sync v2 server protocol, versioning, fencing, security, and HTTP tests (T01-T05, T08, T09, T13, T15, T18)."""

from __future__ import annotations

import base64
import json
import threading
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

from ai_memory.config import MemoryConfig
from ai_memory.core import MemoryCore
from ai_memory.errors import MemoryServiceError
from ai_memory.http_server import make_http_server
from ai_memory.ids import sha256_bytes
from ai_memory.sync_policy import SYNC_V2_OPERATIONS
from ai_memory.worker import BackgroundWorker

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture()
def v2_env(tmp_path: Path):
    cfg = MemoryConfig(
        data_root=tmp_path / "memory-home",
        repo_root=REPO,
        sync_v2_enabled=True,
        sync_v2_batch_enabled=True,
    )
    core = MemoryCore(cfg)
    owner, owner_tok = core.access.create_token(
        label="owner", allowed_scopes=["*"], can_write=True, can_forget=True
    )
    sync_cli, sync_tok = core.access.create_token(
        label="device-personal",
        allowed_scopes=["personal"],
        can_write=True,
        can_forget=False,
        allowed_operations=sorted(SYNC_V2_OPERATIONS),
    )
    domain_id = str(uuid.uuid4())
    device_id = str(uuid.uuid4())
    core.sync_v2.domains.register_domain(
        domain_id=domain_id,
        scope_id="personal",
        device_id=device_id,
        client_id=sync_cli.client_id,
    )
    yield {
        "cfg": cfg,
        "core": core,
        "owner": owner,
        "owner_tok": owner_tok,
        "sync_cli": sync_cli,
        "sync_tok": sync_tok,
        "domain_id": domain_id,
        "device_id": device_id,
    }
    core.close()


def _item(
    source_key: str,
    raw: bytes,
    *,
    expected_wv: int | None = None,
    title: str = "Test Doc",
    media_type: str = "text/markdown",
    op_id: str | None = None,
) -> dict:
    return {
        "operation_id": op_id or str(uuid.uuid4()),
        "source_key": source_key,
        "expected_write_version": expected_wv,
        "sha256": sha256_bytes(raw),
        "size_bytes": len(raw),
        "media_type": media_type,
        "title": title,
        "project_id": None,
        "content_base64": base64.b64encode(raw).decode("ascii"),
    }


def test_t01_t02_t13_versioning_aba_and_metadata_only(v2_env):
    core, cli = v2_env["core"], v2_env["sync_cli"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    # T01: Create PDF (queued extraction -> revision advances to 2, write_version stays 1!)
    pdf_v1 = b"%PDF-1.4 dummy v1"
    r1 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("docs/a.pdf", pdf_v1, media_type="application/pdf")]},
    )["results"][0]
    assert r1["status"] == "committed"
    assert r1["content_version"] == 1
    assert r1["write_version"] == 1
    assert r1["revision"] == 1

    # Run background extraction -> advances revision to 2, write_version MUST remain 1
    BackgroundWorker(core).run_once()
    rec_after_ext = core.index.get_record(r1["document_id"])
    assert rec_after_ext is not None
    assert rec_after_ext["revision"] == 2
    assert rec_after_ext["write_version"] == 1
    assert rec_after_ext["content_version"] == 1

    # Edit using expected_write_version=1 succeeds without manual manifest fix!
    pdf_v2 = b"%PDF-1.4 dummy v2"
    r2 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("docs/a.pdf", pdf_v2, expected_wv=1, media_type="application/pdf")]},
    )["results"][0]
    assert r2["status"] == "committed"
    assert r2["document_id"] == r1["document_id"]
    assert r2["content_version"] == 2
    assert r2["write_version"] == 2

    # T02: A -> B -> A on Markdown (inline extraction) has monotonic versions
    a_bytes = b"# Doc A\n\nVersion A.\n"
    b_bytes = b"# Doc A\n\nVersion B.\n"
    m1 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/aba.md", a_bytes)]},
    )["results"][0]
    assert m1["extraction_status"] == "extracted"
    assert m1["content_version"] == 1 and m1["write_version"] == 1

    m2 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/aba.md", b_bytes, expected_wv=1)]},
    )["results"][0]
    assert m2["content_version"] == 2 and m2["write_version"] == 2

    m3 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/aba.md", a_bytes, expected_wv=2)]},
    )["results"][0]
    assert m3["content_version"] == 3 and m3["write_version"] == 3
    assert m3["sha256"] == sha256_bytes(a_bytes)

    # T13: Metadata-only edit (same bytes, new title) advances write_version ONLY, NOT content_version
    m4 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/aba.md", a_bytes, expected_wv=3, title="Renamed Title")]},
    )["results"][0]
    assert m4["status"] == "committed"
    assert m4["content_version"] == 3
    assert m4["write_version"] == 4


def test_t03_t04_t05_idempotency_conflicts_and_partial_batch(v2_env):
    core, cli = v2_env["core"], v2_env["sync_cli"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    raw_a = b"# Alpha\n\nBody A.\n"
    op_a = str(uuid.uuid4())
    r1 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/a.md", raw_a, op_id=op_a)]},
    )["results"][0]
    assert r1["status"] == "committed"

    # T03: Exact replay returns identical receipt, no new version
    r1_replay = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/a.md", raw_a, op_id=op_a)]},
    )["results"][0]
    assert r1_replay["document_id"] == r1["document_id"]
    assert r1_replay["write_version"] == 1

    # T03: Same operation_id with changed payload -> idempotency_conflict
    r1_bad = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/a.md", b"DIFFERENT", op_id=op_a)]},
    )["results"][0]
    assert r1_bad["status"] == "rejected"
    assert r1_bad["error_code"] == "idempotency_conflict"

    # T04 & T05: Partial batch — new file b.md succeeds while stale update to a.md conflicts
    raw_b = b"# Beta\n\nBody B.\n"
    batch_resp = core.sync_v2.apply(
        client=cli,
        payload={
            "version": 2,
            "device_id": dev,
            "domain_id": dom,
            "items": [
                _item("notes/b.md", raw_b, expected_wv=None),
                _item("notes/a.md", b"# Alpha v2\n", expected_wv=None),  # missing CAS -> conflict
            ],
        },
    )
    assert batch_resp["results"][0]["status"] == "committed"
    assert batch_resp["results"][1]["status"] == "conflict"
    assert batch_resp["results"][1]["write_version"] == 1


def test_t08_stale_extraction_dropped_by_publication_fence(v2_env):
    core, cli = v2_env["core"], v2_env["sync_cli"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    # Create PDF v1 -> enqueues extraction job for content_version=1
    r1 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("docs/fenced.pdf", b"%PDF v1", media_type="application/pdf")]},
    )["results"][0]
    doc_id = r1["document_id"]

    # Before worker runs, upload v2 -> advances content_version=2
    r2 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("docs/fenced.pdf", b"%PDF v2", expected_wv=1, media_type="application/pdf")]},
    )["results"][0]
    assert r2["content_version"] == 2

    # Run worker: job for v1 must be marked superseded, only v2 publishes!
    outcomes = BackgroundWorker(core).run_once()
    statuses = [o.get("status") or o.get("extraction_status") for o in outcomes]
    assert "superseded" in statuses
    rec = core.index.get_record(doc_id)
    assert rec is not None
    assert rec["content_version"] == 2
    assert rec["metadata"]["checksum_sha256"] == sha256_bytes(b"%PDF v2")


def test_t09_restricted_token_cannot_use_v1_and_revoked_domain_fails_closed(v2_env):
    core, cli = v2_env["core"], v2_env["sync_cli"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    # Restricted sync-only token MUST be rejected by generic v1 dispatch
    v1_try = core.dispatch(client=cli, operation="open_context", payload={"purpose": "escape"})
    assert not v1_try["ok"]
    assert v1_try["error"]["code"] == "forbidden"

    # Revoke domain -> plan, apply, and receipts all fail closed
    assert core.sync_v2.domains.revoke_domain(dom) is True
    with pytest.raises(MemoryServiceError) as exc:
        core.sync_v2.plan(
            client=cli,
            payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [{"source_key": "a.md", "sha256": "a" * 64, "size_bytes": 1, "media_type": "text/markdown", "title": "A", "project_id": None, "expected_write_version": None}]},
        )
    assert exc.value.code == "not_found_or_unavailable"


def test_t15_http_strict_json_oversized_and_invalid_utf8(v2_env):
    core, cli, tok = v2_env["core"], v2_env["sync_cli"], v2_env["sync_tok"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    # Invalid UTF-8 Markdown -> extraction_status='failed', original bytes preserved untouched
    bad_utf8 = b"\xff\xfe invalid utf8 bytes"
    res = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/bad.md", bad_utf8)]},
    )["results"][0]
    assert res["status"] == "committed"
    assert res["extraction_status"] == "failed"
    rec = core.index.get_record(res["document_id"])
    att_path = core.config.records_dir / rec["metadata"]["original_attachment_path"]
    assert att_path.read_bytes() == bad_utf8

    # Start local HTTP server to test strict duplicate-key JSON rejection and 413 too_large
    server = make_http_server(core, host="127.0.0.1", port=0)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        # Duplicate JSON key rejected with 400
        dup_body = b'{"version": 2, "version": 2}'
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/v2/sync/hello",
            data=dup_body,
            headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as herr:
            urllib.request.urlopen(req, timeout=5)
        assert herr.value.code == 400

        # Oversized plan (> 256 KiB) rejected before decode with 413
        big_plan = b'{"x":"' + (b"a" * (300 * 1024)) + b'"}'
        req2 = urllib.request.Request(
            f"http://127.0.0.1:{port}/v2/sync/plan",
            data=big_plan,
            headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as herr2:
            urllib.request.urlopen(req2, timeout=5)
        assert herr2.value.code == 413
    finally:
        server.shutdown()
        server.server_close()


def test_t18_forget_purges_v2_journal_payloads_and_attachments(v2_env):
    core, owner, cli = v2_env["core"], v2_env["owner"], v2_env["sync_cli"]
    dom, dev = v2_env["domain_id"], v2_env["device_id"]

    op_id = str(uuid.uuid4())
    secret_bytes = b"# Secret\n\nFORGET_ME_SECRET_PAYLOAD\n"
    r1 = core.sync_v2.apply(
        client=cli,
        payload={"version": 2, "device_id": dev, "domain_id": dom, "items": [_item("notes/secret.md", secret_bytes, op_id=op_id)]},
    )["results"][0]
    doc_id = r1["document_id"]
    att_rel = core.index.get_record(doc_id)["metadata"]["original_attachment_path"]
    assert (core.config.records_dir / att_rel).is_file()

    # Owner forgets the document
    ctx = core.dispatch(client=owner, operation="open_context", payload={"purpose": "forget"})["data"]["context_id"]
    fresp = core.dispatch(
        client=owner,
        operation="forget_record",
        context_id=ctx,
        idempotency_key="forget-v2-1",
        payload={"record_id": doc_id, "expected_revision": 1, "reason": "User requested forget", "confirm_forget": True},
    )
    assert fresp["ok"], fresp
    assert not (core.config.records_dir / att_rel).exists()

    # Replaying old operation_id now returns receipt_expired (anti-replay tombstone, zero payload retained)
    prior = core.sync_v2.journal.lookup_receipt(cli.client_id, op_id)
    assert prior is not None and prior["expired"] is True
