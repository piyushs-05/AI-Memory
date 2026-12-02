"""Batched atomic file publication (shared directory fsyncs) and index projection for Sync v2 (Section 9)."""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from typing import Any

from .storage import _fsync_dir, ensure_within
from .sync_journal import PreparedTarget


def _bytes_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def publish_targets_batched(
    data_root: Path,
    item_targets: dict[str, list[PreparedTarget]],
    *,
    allow_after_hash: bool = False,
    fail_after_first_replace: bool = False,
) -> tuple[list[str], list[str], dict[str, str]]:
    """
    Publish staged targets for a batch of items with per-file fsync and grouped directory fsyncs (Section 9 step 4):
    - Rechecks each item's disk hashes right before replacing any target for that item.
    - If an external edit is detected BEFORE any target of an item is written -> conflict_item_ids.
    - If a failure occurs mid-item after replacing at least one target -> repair_item_ids.
    - Flushes every affected parent directory ONCE at the end of the batch.
    Returns (succeeded_item_ids, conflict_item_ids, repair_item_errors).
    """
    succeeded: list[str] = []
    conflicts: list[str] = []
    repairs: dict[str, str] = {}
    dirty_dirs: set[Path] = set()

    for item_id, targets in item_targets.items():
        # 1. Pre-publish hash check for ALL targets of this item
        item_conflict = False
        for t in targets:
            dest = ensure_within(data_root, data_root / t.relative_target)
            cur_hash = _bytes_sha256(dest.read_bytes()) if dest.is_file() else None
            valid_hashes = {t.before_hash, t.after_hash} if allow_after_hash else {t.before_hash}
            if cur_hash not in valid_hashes:
                item_conflict = True
                break
        if item_conflict:
            conflicts.append(item_id)
            continue

        # 2. Stage temp files, fsync each file, then atomically replace
        replaced_count = 0
        staged: list[tuple[Path, Path]] = []
        try:
            for t in targets:
                dest = ensure_within(data_root, data_root / t.relative_target)
                dest.parent.mkdir(parents=True, exist_ok=True)
                # Skip rewrite if already at after_hash during recovery roll-forward
                if allow_after_hash and dest.is_file() and _bytes_sha256(dest.read_bytes()) == t.after_hash:
                    continue
                fd, tmp_name = tempfile.mkstemp(prefix=f".{dest.name}.", suffix=".v2tmp", dir=str(dest.parent))
                tmp_path = Path(tmp_name)
                try:
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(t.after_bytes)
                        handle.flush()
                        os.fsync(handle.fileno())
                except Exception:
                    tmp_path.unlink(missing_ok=True)
                    raise
                staged.append((tmp_path, dest))

            for idx, (tmp_path, dest) in enumerate(staged):
                os.replace(tmp_path, dest)
                dirty_dirs.add(dest.parent)
                replaced_count += 1
                if fail_after_first_replace and idx == 0:
                    raise RuntimeError("Simulated crash mid-item replacement")

            succeeded.append(item_id)
        except Exception as exc:
            # Clean up any unreplaced temp files
            for tmp_path, _ in staged:
                tmp_path.unlink(missing_ok=True)
            if replaced_count > 0:
                repairs[item_id] = f"partial_publish_failed:{type(exc).__name__}"
            else:
                repairs[item_id] = f"stage_failed:{type(exc).__name__}"
            if fail_after_first_replace:
                raise

    # 3. Flush each affected directory ONCE after replacements
    for d in sorted(dirty_dirs):
        _fsync_dir(d)

    return succeeded, conflicts, repairs
