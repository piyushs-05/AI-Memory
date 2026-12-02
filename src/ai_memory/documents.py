"""Bounded PDF/text extraction, OCR fallback, and attachment cleanup (Design Section 13, R14/R19)."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

from .config import MemoryConfig
from .errors import MemoryServiceError
from .ids import utc_now_iso
from .storage import atomic_write_bytes, atomic_write_json, ensure_within

MAX_EXTRACTION_TIMEOUT_SECS = 30
MAX_OCR_PAGES = 20
MAX_EXCERPT_CHARS_IN_NOTE = 20_000
MAX_CACHED_TEXT_CHARS = 200_000
DEFAULT_READ_DOC_MAX_CHARS = 8_000
MAX_READ_DOC_MAX_CHARS = 20_000
MAX_READ_DOC_UTF8_BYTES = 65_536
EXTRACTOR_VERSION = "2"
INLINE_TEXT_MAX_BYTES = 256 * 1024  # 256 KiB

_SOURCE_KEY_SEG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._ -]{0,179}$")
_INLINE_TEXT_MEDIA_TYPES = frozenset(
    {"text/markdown", "text/plain", "text/x-markdown", "text/csv", "application/json"}
)
_INLINE_TEXT_EXTS = frozenset({".md", ".markdown", ".txt"})


def normalize_source_key(raw_key: str | None) -> str:
    """Validate and normalize a relative POSIX source_key for sync_document."""
    if not isinstance(raw_key, str) or not raw_key.strip():
        raise MemoryServiceError("source_key_invalid", "source_key must be a non-empty relative POSIX path")
    if "\\" in raw_key or "\x00" in raw_key or any(ord(ch) < 32 for ch in raw_key):
        raise MemoryServiceError("source_key_invalid", "source_key contains forbidden characters")
    if raw_key.startswith("/") or re.match(r"^[A-Za-z]:", raw_key):
        raise MemoryServiceError("source_key_invalid", "source_key must be relative, not an absolute path")
    cleaned = raw_key.strip()
    if len(cleaned) > 512:
        raise MemoryServiceError("source_key_invalid", "source_key exceeds max length (512)")
    parts = [p for p in PurePosixPath(cleaned).parts if p not in ("", ".")]
    if not parts or len(parts) > 8:
        raise MemoryServiceError("source_key_invalid", "source_key must have between 1 and 8 path segments")
    for seg in parts:
        if seg in (".", "..") or not _SOURCE_KEY_SEG_RE.match(seg):
            raise MemoryServiceError("source_key_invalid", f"Invalid source_key segment: '{seg}'")
    return "/".join(parts)


def extraction_cache_path(config: MemoryConfig, doc_id: str) -> Path:
    return ensure_within(config.runtime_dir, config.runtime_dir / "extractions" / f"{doc_id}.json")


def versioned_extraction_cache_path(
    config: MemoryConfig, doc_id: str, content_version: int, checksum_sha256: str
) -> Path:
    short_hash = checksum_sha256[:16]
    return ensure_within(
        config.runtime_dir,
        config.runtime_dir / "extractions" / f"{doc_id}--v{content_version}--{short_hash}.json",
    )


def read_extraction_cache(
    config: MemoryConfig,
    doc_id: str,
    *,
    content_version: int | None = None,
    checksum_sha256: str | None = None,
) -> dict[str, Any] | None:
    """Load bounded extraction cache JSON for a document (prefers version-bound cache when provided)."""
    candidates: list[Path] = []
    if content_version is not None and checksum_sha256:
        candidates.append(versioned_extraction_cache_path(config, doc_id, content_version, checksum_sha256))
    candidates.append(extraction_cache_path(config, doc_id))
    for path in candidates:
        if not path.is_file():
            continue
        try:
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            continue
    return None


def invalidate_extraction_cache(config: MemoryConfig, doc_id: str) -> bool:
    """Remove any cached extraction output (legacy and versioned) so updated bytes are re-extracted cleanly."""
    removed = False
    ext_dir = config.runtime_dir / "extractions"
    if ext_dir.is_dir():
        for p in ext_dir.glob(f"{doc_id}*.json"):
            if p.name == f"{doc_id}.json" or p.name.startswith(f"{doc_id}--"):
                try:
                    p.unlink()
                    removed = True
                except OSError:
                    pass
    return removed


def is_inline_text_eligible(raw_bytes: bytes, media_type: str, filename: str, *, max_bytes: int = INLINE_TEXT_MAX_BYTES) -> bool:
    if len(raw_bytes) > max_bytes:
        return False
    mt = (media_type or "").split(";", 1)[0].strip().lower()
    ext = Path(filename or "").suffix.lower()
    return mt in _INLINE_TEXT_MEDIA_TYPES or ext in _INLINE_TEXT_EXTS


def extract_inline_text_bytes(
    *,
    doc_id: str,
    raw_bytes: bytes,
    checksum_sha256: str,
    content_version: int,
) -> dict[str, Any]:
    """
    Deterministic strict UTF-8 inline extraction for small text/Markdown documents (Sync v2 Section 10).
    Invalid UTF-8 yields extraction_status='failed' without rewriting original bytes.
    """
    try:
        decoded = raw_bytes.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        return {
            "doc_id": doc_id,
            "content_version": content_version,
            "checksum_sha256": checksum_sha256,
            "extractor_version": EXTRACTOR_VERSION,
            "extraction_status": "failed",
            "page_count": None,
            "pages": [],
            "extracted_at": utc_now_iso(),
            "error": f"Invalid UTF-8 text: {exc.reason}",
        }
    text = decoded[:MAX_CACHED_TEXT_CHARS]
    return {
        "doc_id": doc_id,
        "content_version": content_version,
        "checksum_sha256": checksum_sha256,
        "extractor_version": EXTRACTOR_VERSION,
        "extraction_status": "extracted",
        "page_count": 1,
        "pages": [{"page": 1, "text": text}],
        "extracted_at": utc_now_iso(),
        "error": None,
    }


def render_document_companion_body(
    meta: dict[str, Any], *, extraction_result: dict[str, Any] | None = None
) -> str:
    """Render deterministic Markdown companion body for a document record."""
    status = str(meta.get("extraction_status") or "pending")
    lines = [
        f"# {meta['title']}",
        "",
        "## Metadata",
    ]
    if meta.get("source_key"):
        lines.append(f"- Source key: `{meta['source_key']}`")
    if meta.get("domain_id"):
        lines.append(f"- Domain ID: `{meta['domain_id']}`")
    lines.extend(
        [
            f"- Original filename: `{meta['original_filename']}`",
            f"- Media type: `{meta['media_type']}`",
            f"- Checksum (SHA-256): `{meta['checksum_sha256']}`",
            f"- Extraction status: `{status}`",
        ]
    )
    if meta.get("page_count"):
        lines.append(f"- Page count: `{meta['page_count']}`")
    if extraction_result is not None:
        lines.extend(["", "## Extracted Excerpts"])
        pages = extraction_result.get("pages") or []
        if pages:
            budget = MAX_EXCERPT_CHARS_IN_NOTE
            for p in pages:
                if budget <= 0:
                    break
                chunk = str(p.get("text") or "")[:budget]
                lines.append(f"\n### Page {p['page']}\n\n{chunk}")
                budget -= len(chunk)
        elif extraction_result.get("error"):
            lines.append(f"_Extraction failed: {extraction_result['error']}_")
        else:
            lines.append("_No text extracted._")
    return "\n".join(lines).rstrip() + "\n"


def archive_attachment_revision(
    config: MemoryConfig, *, doc_id: str, revision: int, original_attachment_path: str | None
) -> Path | None:
    """Preserve prior document binary bytes inside records/revisions/<doc_id>/ for recovery and forget cleanup."""
    if not original_attachment_path:
        return None
    att_path = ensure_within(config.records_dir, config.records_dir / original_attachment_path)
    if not att_path.is_file():
        return None
    rev_dir = ensure_within(config.records_dir, config.records_dir / "revisions" / doc_id)
    rev_dir.mkdir(parents=True, exist_ok=True)
    snap_path = rev_dir / f"att_rev_{revision:04d}{att_path.suffix}"
    if not snap_path.exists():
        atomic_write_bytes(snap_path, att_path.read_bytes())
    return snap_path


def slice_text_bounded(
    text: str, *, offset: int, max_chars: int, max_utf8_bytes: int = MAX_READ_DOC_UTF8_BYTES
) -> tuple[str, int, bool]:
    """Slice text from `offset` on Unicode code-point boundaries respecting both char and UTF-8 byte caps."""
    if offset < 0:
        offset = 0
    if offset >= len(text):
        return "", len(text), False
    chunk = text[offset : offset + max_chars]
    encoded = chunk.encode("utf-8")
    if len(encoded) > max_utf8_bytes:
        # Shrink safely on code-point boundary
        lo, hi = 0, len(chunk)
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if len(chunk[:mid].encode("utf-8")) <= max_utf8_bytes:
                lo = mid
            else:
                hi = mid - 1
        chunk = chunk[:lo]
    next_offset = offset + len(chunk)
    return chunk, next_offset, next_offset < len(text)


def delete_document_artifacts(
    config: MemoryConfig, *, doc_id: str, original_attachment_path: str | None
) -> dict[str, bool]:
    """Delete original binary attachment and any cached extraction output (R14)."""
    removed_original = False
    removed_cache = False

    if original_attachment_path:
        att_path = ensure_within(config.records_dir, config.records_dir / original_attachment_path)
        if att_path.is_file():
            att_path.unlink()
            removed_original = True

    removed_cache = invalidate_extraction_cache(config, doc_id)

    return {"removed_original": removed_original, "removed_cache": removed_cache}


def extract_document_content(
    config: MemoryConfig,
    *,
    doc_id: str,
    original_attachment_path: str,
    media_type: str,
) -> dict[str, Any]:
    """
    Extract page-referenced text from an ingested document with bounded timeouts.
    Preserves the original binary untouched.
    """
    att_path = ensure_within(config.records_dir, config.records_dir / original_attachment_path)
    if not att_path.is_file():
        return {
            "extraction_status": "failed",
            "page_count": None,
            "pages": [],
            "error": "Original attachment file missing",
        }

    if media_type.startswith("text/") or att_path.suffix.lower() in (".txt", ".md", ".csv", ".json"):
        try:
            text = att_path.read_text(encoding="utf-8", errors="replace")[:MAX_CACHED_TEXT_CHARS]
            result = {
                "doc_id": doc_id,
                "extraction_status": "extracted",
                "page_count": 1,
                "pages": [{"page": 1, "text": text}],
                "extracted_at": utc_now_iso(),
                "error": None,
            }
            atomic_write_json(extraction_cache_path(config, doc_id), result)
            return result
        except Exception as exc:
            return {"extraction_status": "failed", "page_count": None, "pages": [], "error": str(exc)}

    if media_type == "application/pdf" or att_path.suffix.lower() == ".pdf":
        return _extract_pdf(config, doc_id=doc_id, pdf_path=att_path)

    return {
        "doc_id": doc_id,
        "extraction_status": "skipped",
        "page_count": None,
        "pages": [],
        "extracted_at": utc_now_iso(),
        "error": f"Unsupported media type for text extraction: {media_type}",
    }


def _extract_pdf(config: MemoryConfig, *, doc_id: str, pdf_path: Path) -> dict[str, Any]:
    pdftotext = shutil.which("pdftotext")
    pdfinfo = shutil.which("pdfinfo")
    page_count: int | None = None

    if pdfinfo:
        try:
            info = subprocess.run(
                [pdfinfo, str(pdf_path)],
                capture_output=True,
                text=True,
                timeout=MAX_EXTRACTION_TIMEOUT_SECS,
                check=False,
            )
            if info.returncode == 0:
                m = re.search(r"^Pages:\s+(\d+)", info.stdout, flags=re.MULTILINE)
                if m:
                    page_count = int(m.group(1))
        except Exception:
            pass

    pages: list[dict[str, Any]] = []
    if pdftotext:
        try:
            proc = subprocess.run(
                [pdftotext, "-enc", "UTF-8", str(pdf_path), "-"],
                capture_output=True,
                text=True,
                timeout=MAX_EXTRACTION_TIMEOUT_SECS,
                check=False,
            )
            if proc.returncode == 0:
                raw_pages = proc.stdout.split("\f")
                for idx, chunk in enumerate(raw_pages, start=1):
                    cleaned = chunk.strip()
                    if cleaned:
                        pages.append({"page": idx, "text": cleaned})
                if page_count is None and pages:
                    page_count = len(pages)
            else:
                return {
                    "doc_id": doc_id,
                    "extraction_status": "failed",
                    "page_count": page_count,
                    "pages": [],
                    "extracted_at": utc_now_iso(),
                    "error": f"pdftotext failed: {proc.stderr.strip()[:300]}",
                }
        except subprocess.TimeoutExpired:
            return {
                "doc_id": doc_id,
                "extraction_status": "failed",
                "page_count": page_count,
                "pages": [],
                "extracted_at": utc_now_iso(),
                "error": "pdftotext timed out",
            }

    if pages:
        result = {
            "doc_id": doc_id,
            "extraction_status": "extracted",
            "page_count": page_count or len(pages),
            "pages": pages,
            "extracted_at": utc_now_iso(),
            "error": None,
        }
        atomic_write_json(extraction_cache_path(config, doc_id), result)
        return result

    # OCR fallback when pdftotext returned no text (scanned PDF)
    pdftoppm = shutil.which("pdftoppm")
    tesseract = shutil.which("tesseract")
    if pdftoppm and tesseract:
        ocr_pages = _ocr_pdf(pdf_path, pdftoppm=pdftoppm, tesseract=tesseract, max_pages=MAX_OCR_PAGES)
        if ocr_pages:
            result = {
                "doc_id": doc_id,
                "extraction_status": "ocr_extracted",
                "page_count": page_count or len(ocr_pages),
                "pages": ocr_pages,
                "extracted_at": utc_now_iso(),
                "error": None,
            }
            atomic_write_json(extraction_cache_path(config, doc_id), result)
            return result

    status = "failed" if not pdftotext else "extracted"
    err = "No PDF text extractor (pdftotext) available on host" if not pdftotext else None
    result = {
        "doc_id": doc_id,
        "extraction_status": status,
        "page_count": page_count,
        "pages": [],
        "extracted_at": utc_now_iso(),
        "error": err,
    }
    atomic_write_json(extraction_cache_path(config, doc_id), result)
    return result


def _ocr_pdf(pdf_path: Path, *, pdftoppm: str, tesseract: str, max_pages: int) -> list[dict[str, Any]]:
    ocr_pages: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory(prefix="aim-ocr-") as tmpdir:
        prefix = str(Path(tmpdir) / "page")
        try:
            subprocess.run(
                [pdftoppm, "-png", "-r", "150", "-l", str(max_pages), str(pdf_path), prefix],
                capture_output=True,
                timeout=MAX_EXTRACTION_TIMEOUT_SECS,
                check=True,
            )
        except Exception:
            return []
        for idx, img_path in enumerate(sorted(Path(tmpdir).glob("page-*.png")), start=1):
            try:
                proc = subprocess.run(
                    [tesseract, str(img_path), "stdout", "-l", "eng"],
                    capture_output=True,
                    text=True,
                    timeout=MAX_EXTRACTION_TIMEOUT_SECS,
                    check=False,
                )
                if proc.returncode == 0 and proc.stdout.strip():
                    ocr_pages.append({"page": idx, "text": proc.stdout.strip()})
            except Exception:
                continue
    return ocr_pages
