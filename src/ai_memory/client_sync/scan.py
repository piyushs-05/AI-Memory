"""Safe filesystem scanner and TOCTOU-checked file snapshotting (Section 6 & T10/T11)."""

from __future__ import annotations

import hashlib
import mimetypes
import os
import stat
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ..errors import MemoryServiceError
from ..sync_models import normalize_v2_source_key
from .config import DomainConfig

_MEDIA_BY_EXT: dict[str, str] = {
    ".md": "text/markdown",
    ".markdown": "text/markdown",
    ".txt": "text/plain",
    ".csv": "text/csv",
    ".json": "application/json",
    ".pdf": "application/pdf",
}

_EXCLUDED_NAMES = frozenset({".ai-memory-sync.json", ".DS_Store", "Thumbs.db"})


@dataclass(frozen=True)
class StableSnapshot:
    domain_id: str
    source_key: str
    file_identity: str
    size_bytes: int
    mtime_ns: int
    sha256: str
    media_type: str
    title: str
    raw_bytes: bytes


@dataclass
class ScanResult:
    domain_id: str
    root_available: bool
    scan_complete: bool
    selected_only: bool
    seen_keys: list[str] = field(default_factory=list)
    changed_snapshots: list[StableSnapshot] = field(default_factory=list)
    errors: list[dict[str, str]] = field(default_factory=list)


def _file_identity_from_stat(st: os.stat_result) -> str:
    return f"{getattr(st, 'st_dev', 0)}:{getattr(st, 'st_ino', 0)}"


def _guess_media_type(path: Path) -> str:
    ext = path.suffix.lower()
    if ext in _MEDIA_BY_EXT:
        return _MEDIA_BY_EXT[ext]
    guessed, _ = mimetypes.guess_type(path.name)
    return guessed or "application/octet-stream"


def _derive_title(path: Path) -> str:
    stem = path.stem.replace("_", " ").replace("-", " ").strip()
    return stem or path.name


class FileScanner:
    """
    Validates root containment, rejects symlinks/reparse points, detects case/NFC collisions,
    and performs stat-before -> read -> stat-after snapshotting.
    """

    def snapshot(self, registration: DomainConfig, key: str) -> StableSnapshot:
        root = Path(registration.root)
        if not root.exists() or not root.is_dir() or root.is_symlink():
            raise MemoryServiceError("temporarily_unavailable", "Domain root unavailable")

        norm_key = normalize_v2_source_key(key)
        resolved_root = root.resolve()
        candidate = root.joinpath(*norm_key.split("/"))

        # Walk every component to reject symlinks/reparse points before opening (T10)
        cur = root
        for seg in norm_key.split("/"):
            cur = cur / seg
            if cur.is_symlink():
                raise MemoryServiceError("validation_failed", f"Symlink rejected: {norm_key}")
        resolved_candidate = candidate.resolve()
        if not resolved_candidate.is_relative_to(resolved_root):
            raise MemoryServiceError("validation_failed", f"Path escapes domain root: {norm_key}")

        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(candidate), flags)
        except OSError as exc:
            raise MemoryServiceError("not_found_or_unavailable", f"Cannot open '{norm_key}': {exc}") from exc

        try:
            st1 = os.fstat(fd)
            if not stat.S_ISREG(st1.st_mode):
                raise MemoryServiceError("validation_failed", f"Not a regular file: {norm_key}")
            if st1.st_size > registration.max_file_bytes:
                raise MemoryServiceError(
                    "too_large",
                    f"File '{norm_key}' ({st1.st_size} bytes) exceeds limit ({registration.max_file_bytes})",
                )
            chunks: list[bytes] = []
            total = 0
            hasher = hashlib.sha256()
            while True:
                buf = os.read(fd, 65536)
                if not buf:
                    break
                total += len(buf)
                if total > registration.max_file_bytes:
                    raise MemoryServiceError("too_large", f"File '{norm_key}' grew past size limit during read")
                hasher.update(buf)
                chunks.append(buf)
            st2 = os.fstat(fd)
        finally:
            os.close(fd)

        # Verify file did not change during read (TOCTOU guard)
        if (
            _file_identity_from_stat(st1) != _file_identity_from_stat(st2)
            or st1.st_size != st2.st_size
            or st1.st_mtime_ns != st2.st_mtime_ns
        ):
            raise MemoryServiceError(
                "temporarily_unavailable",
                f"File '{norm_key}' changed during snapshot; will retry",
                retryable=True,
            )

        raw_bytes = b"".join(chunks)
        return StableSnapshot(
            domain_id=registration.domain_id,
            source_key=norm_key,
            file_identity=_file_identity_from_stat(st2),
            size_bytes=len(raw_bytes),
            mtime_ns=st2.st_mtime_ns,
            sha256=hasher.hexdigest(),
            media_type=_guess_media_type(candidate),
            title=_derive_title(candidate),
            raw_bytes=raw_bytes,
        )

    def scan(
        self,
        registration: DomainConfig,
        selected_keys: list[str] | None = None,
        known_files: dict[str, dict[str, Any]] | None = None,
        *,
        force_rehash: bool = False,
    ) -> ScanResult:
        """
        Scan a registered domain root (or selected_keys subset).
        Never implies deletion unless root_available AND scan_complete AND NOT selected_only (I08, T11).
        """
        root = Path(registration.root)
        selected_only = selected_keys is not None
        if not root.exists() or not root.is_dir() or root.is_symlink():
            return ScanResult(
                domain_id=registration.domain_id,
                root_available=False,
                scan_complete=False,
                selected_only=selected_only,
                errors=[{"source_key": "", "error_code": "root_unavailable", "message": "Domain root is unavailable"}],
            )

        resolved_root = root.resolve()
        known = known_files or {}
        seen_keys: list[str] = []
        changed: list[StableSnapshot] = []
        errors: list[dict[str, str]] = []
        casefold_map: dict[str, str] = {}
        nfc_map: dict[str, str] = {}
        scan_complete = True

        candidates: list[tuple[str, Path]] = []
        if selected_keys is not None:
            for raw_k in selected_keys:
                try:
                    nk = normalize_v2_source_key(raw_k)
                    p = root.joinpath(*nk.split("/"))
                    candidates.append((nk, p))
                except MemoryServiceError as exc:
                    errors.append({"source_key": str(raw_k), "error_code": exc.code, "message": exc.message})
        else:
            try:
                for dirpath, dirnames, filenames in os.walk(root, followlinks=False):
                    dp = Path(dirpath)
                    # Prune hidden directories and symlinks
                    dirnames[:] = sorted(
                        d for d in dirnames if not d.startswith(".") and not (dp / d).is_symlink()
                    )
                    for fname in sorted(filenames):
                        if fname.startswith(".") or fname in _EXCLUDED_NAMES:
                            continue
                        fp = dp / fname
                        if fp.is_symlink():
                            errors.append(
                                {"source_key": fname, "error_code": "validation_failed", "message": "Symlink skipped"}
                            )
                            continue
                        if registration.extensions and fp.suffix.lower() not in registration.extensions:
                            continue
                        rel_posix = fp.relative_to(root).as_posix()
                        nfc_key = unicodedata.normalize("NFC", rel_posix)
                        if nfc_key in nfc_map and nfc_map[nfc_key] != rel_posix:
                            errors.append(
                                {
                                    "source_key": nfc_key,
                                    "error_code": "validation_failed",
                                    "message": "Unicode NFC normalization collision detected",
                                }
                            )
                            scan_complete = False
                            continue
                        nfc_map[nfc_key] = rel_posix

                        cf = nfc_key.casefold()
                        if cf in casefold_map and casefold_map[cf] != nfc_key:
                            errors.append(
                                {
                                    "source_key": nfc_key,
                                    "error_code": "validation_failed",
                                    "message": f"Case-insensitive collision with '{casefold_map[cf]}'",
                                }
                            )
                            scan_complete = False
                            continue
                        casefold_map[cf] = nfc_key

                        try:
                            norm_key = normalize_v2_source_key(nfc_key)
                            if not fp.resolve().is_relative_to(resolved_root):
                                raise MemoryServiceError("validation_failed", "Path escapes domain root")
                            candidates.append((norm_key, fp))
                        except MemoryServiceError as exc:
                            errors.append({"source_key": rel_posix, "error_code": exc.code, "message": exc.message})
            except OSError as exc:
                return ScanResult(
                    domain_id=registration.domain_id,
                    root_available=False,
                    scan_complete=False,
                    selected_only=selected_only,
                    errors=[{"source_key": "", "error_code": "root_unavailable", "message": str(exc)}],
                )

        for norm_key, fp in candidates:
            seen_keys.append(norm_key)
            if not force_rehash and norm_key in known:
                try:
                    st = os.lstat(fp)
                    if stat.S_ISLNK(st.st_mode):
                        errors.append(
                            {"source_key": norm_key, "error_code": "validation_failed", "message": "Symlink rejected"}
                        )
                        continue
                    prev = known[norm_key]
                    if (
                        prev.get("file_identity") == _file_identity_from_stat(st)
                        and prev.get("size_bytes") == st.st_size
                        and prev.get("mtime_ns") == st.st_mtime_ns
                        and not prev.get("dirty")
                    ):
                        continue
                except OSError:
                    pass
            try:
                snap = self.snapshot(registration, norm_key)
                changed.append(snap)
            except MemoryServiceError as exc:
                errors.append({"source_key": norm_key, "error_code": exc.code, "message": exc.message})

        return ScanResult(
            domain_id=registration.domain_id,
            root_available=True,
            scan_complete=scan_complete,
            selected_only=selected_only,
            seen_keys=seen_keys,
            changed_snapshots=changed,
            errors=errors,
        )
