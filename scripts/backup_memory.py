"""Consistent owner-only local snapshot. Remote/off-host copies are a separate policy."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import sqlite3
import tarfile
import tempfile
from datetime import datetime, timezone


def backup(data: Path, destination: Path) -> Path:
    os.umask(0o077)
    data = data.resolve()
    destination = destination.resolve()
    if destination == data or data in destination.parents:
        raise ValueError("Backup destination must be outside the data root")
    destination.mkdir(parents=True, exist_ok=True, mode=0o700)
    (data / "runtime").mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    target = destination / ("memory-" + stamp + ".tar.gz")
    with (data / "runtime/write.lock").open("a+b") as lock, tempfile.TemporaryDirectory(prefix="memory-backup-") as temp:
        fcntl.flock(lock, fcntl.LOCK_EX)
        snapshot = Path(temp) / "memory.sqlite3"
        db = data / "runtime/memory.sqlite3"
        if db.exists():
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as source, sqlite3.connect(snapshot) as copied:
                source.backup(copied)
        v2_snapshot = Path(temp) / "sync-journal.sqlite3"
        v2_db = data / "records/sync-journal.sqlite3"
        if v2_db.exists():
            with sqlite3.connect(f"file:{v2_db}?mode=ro", uri=True) as v2_src, sqlite3.connect(v2_snapshot) as v2_dst:
                v2_src.backup(v2_dst)
        partial = target.with_suffix(".partial")
        try:
            with tarfile.open(partial, "w:gz") as archive:
                for path in sorted(data.rglob("*")):
                    relative = path.relative_to(data)
                    if path.is_symlink():
                        raise ValueError("Refusing symlinks in backup data")
                    if not path.is_file() or ".obsidian" in relative.parts:
                        continue
                    if relative.parts[0] == "runtime":
                        continue
                    if relative.as_posix() in (
                        "records/sync-journal.sqlite3",
                        "records/sync-journal.sqlite3-wal",
                        "records/sync-journal.sqlite3-shm",
                    ):
                        continue
                    archive.add(path, arcname=str(relative), recursive=False)
                if snapshot.exists():
                    archive.add(snapshot, arcname="runtime/memory.sqlite3")
                if v2_snapshot.exists():
                    archive.add(v2_snapshot, arcname="records/sync-journal.sqlite3")
            os.replace(partial, target)
        finally:
            partial.unlink(missing_ok=True)
    return target


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps({"backup": str(backup(args.data_root, args.destination))}))
