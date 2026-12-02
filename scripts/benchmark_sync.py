"""Paired synthetic Sync v1 vs Sync v2 benchmark measuring commit time, indexed-ready time, and fsync counts."""

from __future__ import annotations

import base64
import json
import os
import platform
import statistics
import sys
import tempfile
import time
import uuid
from pathlib import Path

from ai_memory.config import MemoryConfig
from ai_memory.core import MemoryCore
from ai_memory.ids import sha256_bytes
from ai_memory.worker import BackgroundWorker


def _run_v1_corpus(n_files: int, file_bytes: int, base_dir: Path) -> dict:
    repo_root = Path(__file__).resolve().parents[1]
    cfg = MemoryConfig(data_root=base_dir / "v1-home", repo_root=repo_root)
    core = MemoryCore(cfg)
    owner, _ = core.access.create_token(label="bench-v1", allowed_scopes=["personal"], can_write=True)
    ctx = core.dispatch(client=owner, operation="open_context", payload={"purpose": "bench"})["data"]["context_id"]

    orig_fsync = os.fsync
    fsync_count = 0

    def counting_fsync(fd: int) -> None:
        nonlocal fsync_count
        fsync_count += 1
        orig_fsync(fd)

    os.fsync = counting_fsync  # type: ignore[assignment]
    try:
        t0 = time.perf_counter()
        for i in range(n_files):
            raw = (f"# Note {i}\n\n" + ("benchmark line\n" * (file_bytes // 15)))[:file_bytes].encode("utf-8")
            res = core.dispatch(
                client=owner,
                operation="sync_document",
                context_id=ctx,
                idempotency_key=f"v1-{i}",
                payload={
                    "scope_id": "personal",
                    "source_key": f"notes/note_{i:03d}.md",
                    "original_filename": f"note_{i:03d}.md",
                    "media_type": "text/markdown",
                    "title": f"Note {i}",
                    "sha256": sha256_bytes(raw),
                    "content_base64": base64.b64encode(raw).decode("ascii"),
                },
            )
            assert res["ok"], res
        commit_ms = (time.perf_counter() - t0) * 1000.0
        commit_fsyncs = fsync_count

        worker = BackgroundWorker(core)
        t1 = time.perf_counter()
        worker.run_once()
        extract_ms = (time.perf_counter() - t1) * 1000.0
        total_ms = (time.perf_counter() - t0) * 1000.0
        total_fsyncs = fsync_count
    finally:
        os.fsync = orig_fsync  # type: ignore[assignment]
        core.close()

    return {
        "commit_ms": round(commit_ms, 2),
        "extract_ms": round(extract_ms, 2),
        "indexed_ready_ms": round(total_ms, 2),
        "commit_fsyncs": commit_fsyncs,
        "total_fsyncs": total_fsyncs,
    }


def _run_v2_corpus(n_files: int, file_bytes: int, base_dir: Path) -> dict:
    repo_root = Path(__file__).resolve().parents[1]
    cfg = MemoryConfig(
        data_root=base_dir / "v2-home",
        repo_root=repo_root,
        sync_v2_enabled=True,
        sync_v2_batch_enabled=True,
    )
    core = MemoryCore(cfg)
    client, _ = core.access.create_token(
        label="bench-v2",
        allowed_scopes=["personal"],
        can_write=True,
        allowed_operations=["sync_v2_hello", "sync_v2_plan", "sync_v2_apply", "sync_v2_receipts", "sync_v2_status"],
    )
    domain_id = str(uuid.uuid4())
    device_id = str(uuid.uuid4())
    core.sync_v2.domains.register_domain(
        domain_id=domain_id, scope_id="personal", device_id=device_id, client_id=client.client_id
    )

    items = []
    for i in range(n_files):
        raw = (f"# Note {i}\n\n" + ("benchmark line\n" * (file_bytes // 15)))[:file_bytes].encode("utf-8")
        items.append(
            {
                "operation_id": str(uuid.uuid4()),
                "source_key": f"notes/note_{i:03d}.md",
                "expected_write_version": None,
                "sha256": sha256_bytes(raw),
                "size_bytes": len(raw),
                "media_type": "text/markdown",
                "title": f"Note {i}",
                "project_id": None,
                "content_base64": base64.b64encode(raw).decode("ascii"),
            }
        )

    orig_fsync = os.fsync
    fsync_count = 0

    def counting_fsync(fd: int) -> None:
        nonlocal fsync_count
        fsync_count += 1
        orig_fsync(fd)

    os.fsync = counting_fsync  # type: ignore[assignment]
    try:
        t0 = time.perf_counter()
        for start in range(0, len(items), 32):
            batch = items[start : start + 32]
            res = core.sync_v2.apply(
                client=client,
                payload={"version": 2, "device_id": device_id, "domain_id": domain_id, "items": batch},
            )
            assert all(r["status"] == "committed" and r["extraction_status"] == "extracted" for r in res["results"]), res
        total_ms = (time.perf_counter() - t0) * 1000.0
        total_fsyncs = fsync_count
    finally:
        os.fsync = orig_fsync  # type: ignore[assignment]
        core.close()

    return {
        "commit_ms": round(total_ms, 2),
        "extract_ms": 0.0,
        "indexed_ready_ms": round(total_ms, 2),
        "commit_fsyncs": total_fsyncs,
        "total_fsyncs": total_fsyncs,
    }


def main() -> None:
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    n_files = int(sys.argv[2]) if len(sys.argv) > 2 else 30
    file_bytes = 4096
    base_parent = Path(sys.argv[3]) if len(sys.argv) > 3 else None

    v1_results = []
    v2_results = []
    for r in range(runs):
        with tempfile.TemporaryDirectory(prefix=f"mnemo-sync-bench-{r}-", dir=base_parent) as td:
            v1_results.append(_run_v1_corpus(n_files, file_bytes, Path(td)))
            v2_results.append(_run_v2_corpus(n_files, file_bytes, Path(td)))

    v1_med_commit = statistics.median(x["commit_ms"] for x in v1_results)
    v2_med_commit = statistics.median(x["commit_ms"] for x in v2_results)
    v1_med_ready = statistics.median(x["indexed_ready_ms"] for x in v1_results)
    v2_med_ready = statistics.median(x["indexed_ready_ms"] for x in v2_results)

    out = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "runs": runs,
        "corpus": f"{n_files}x{file_bytes}B",
        "dir": str(base_parent or tempfile.gettempdir()),
        "v1_median_commit_ms": round(v1_med_commit, 2),
        "v2_median_commit_ms": round(v2_med_commit, 2),
        "commit_speedup_pct": round((1.0 - (v2_med_commit / v1_med_commit)) * 100.0, 1) if v1_med_commit else 0.0,
        "v1_median_indexed_ready_ms": round(v1_med_ready, 2),
        "v2_median_indexed_ready_ms": round(v2_med_ready, 2),
        "indexed_ready_speedup_pct": round((1.0 - (v2_med_ready / v1_med_ready)) * 100.0, 1) if v1_med_ready else 0.0,
        "v1_median_total_fsyncs": int(statistics.median(x["total_fsyncs"] for x in v1_results)),
        "v2_median_total_fsyncs": int(statistics.median(x["total_fsyncs"] for x in v2_results)),
    }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
