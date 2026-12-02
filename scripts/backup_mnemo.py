"""Consistent online snapshot of Mnemo v2 data root (repos, vault, config, and SQLite index)."""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import tarfile
import tempfile


def backup_mnemo(data_root: Path, destination: Path) -> Path:
    os.umask(0o077)
    root = data_root.expanduser().resolve()
    dest = destination.expanduser().resolve()
    dest.mkdir(parents=True, mode=0o700, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archive_path = dest / f"mnemo-{stamp}.tar.gz"
    partial = archive_path.with_suffix(".partial")

    with tempfile.TemporaryDirectory(prefix="mnemo-bkp-") as tmp:
        db_src = root / "runtime" / "mnemo.sqlite3"
        db_snap = Path(tmp) / "mnemo.sqlite3"
        if db_src.is_file():
            with sqlite3.connect(f"file:{db_src}?mode=ro", uri=True) as src_conn, sqlite3.connect(db_snap) as dst_conn:
                src_conn.backup(dst_conn)

        try:
            with tarfile.open(partial, "w:gz") as tar:
                for sub in ("repos", "vault", "config"):
                    sub_dir = root / sub
                    if sub_dir.is_dir():
                        tar.add(sub_dir, arcname=sub)
                if db_snap.is_file():
                    tar.add(db_snap, arcname="runtime/mnemo.sqlite3")
            partial.replace(archive_path)
        finally:
            partial.unlink(missing_ok=True)

    return archive_path


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--data-root", type=Path, required=True)
    p.add_argument("--destination", type=Path, required=True)
    args = p.parse_args()
    out = backup_mnemo(args.data_root, args.destination)
    print(json.dumps({"backup": str(out)}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
