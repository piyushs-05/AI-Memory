"""Secret scrubbing, atomic Markdown note capture, and JSONL session transcript export."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re

from .config import normalize_scope
from .git_sync import sanitize_domain_subpath

_SECRET_PATTERNS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----.*?-----END [A-Z0-9 ]*PRIVATE KEY-----", re.S), "[REDACTED_PRIVATE_KEY]"),
    (re.compile(r"\b(?:mnm|aim)_[A-Za-z0-9_-]{20,}\b"), "[REDACTED_MNEMO_TOKEN]"),
    (re.compile(r"\b(?:sk-[A-Za-z0-9_-]{20,}|AIza[0-9A-Za-z_-]{30,}|AQ\.[0-9A-Za-z_-]{25,})\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\b(?:ghp_[A-Za-z0-9]{25,}|github_pat_[A-Za-z0-9_]{25,})\b"), "[REDACTED_GITHUB_TOKEN]"),
    (re.compile(r"(?i)(sudo\s+pass(?:word)?|password|api[_-]?key|bearer)\s*[:=]\s*([^\s,'\"`]{4,})"), r"\1: [REDACTED]"),
]


def scrub_secrets(text: str) -> str:
    """Redact credentials, API keys, private keys, and passwords before persisting notes or transcripts."""
    out = text
    for pattern, repl in _SECRET_PATTERNS:
        out = pattern.sub(repl, out)
    return out


def append_memory_note(
    *,
    local_root: Path,
    scope: str,
    domain: str,
    note: str,
    kind: str = "note",
    title: str | None = None,
) -> Path:
    """Append a concise timestamped Markdown block into `~/Documents/Mnemo/<scope>/<domain>/memory.md`."""
    norm_scope = normalize_scope(scope)
    dom_rel = sanitize_domain_subpath(domain)
    clean_note = scrub_secrets((note or "").strip())
    if not clean_note:
        raise ValueError("note must be non-empty")

    now = datetime.now(timezone.utc)
    day_str = now.strftime("%Y-%m-%d")
    time_str = now.strftime("%H:%M UTC")
    heading_label = f"{day_str} {time_str} — [{kind}]" + (f" {title.strip()}" if title and title.strip() else "")

    target = local_root / norm_scope / dom_rel / "memory.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        header = f"# {dom_rel} — Memory Log\n\n"
        target.write_text(header, encoding="utf-8")

    entry = f"\n## {heading_label}\n\n{clean_note}\n"
    with target.open("a", encoding="utf-8") as fh:
        fh.write(entry)
    return target


def capture_jsonl_transcript(
    jsonl_path: Path,
    *,
    local_root: Path,
    scope: str = "personal",
    domain: str = "_sessions",
    session_label: str | None = None,
) -> Path | None:
    """Convert an agent JSONL transcript into a clean, secret-scrubbed Markdown log for Git sync."""
    src = jsonl_path.expanduser().resolve()
    if not src.is_file():
        return None

    turns: list[tuple[str, str]] = []
    for raw_line in src.read_text(encoding="utf-8", errors="replace").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        if not isinstance(obj, dict):
            continue
        role = str(obj.get("role") or obj.get("speaker") or obj.get("type") or "").lower()
        content = obj.get("content") or obj.get("text") or obj.get("message")
        if isinstance(content, list):
            parts = [str(p.get("text") or "") for p in content if isinstance(p, dict) and p.get("text")]
            text = "\n".join(parts).strip()
        elif isinstance(content, str):
            text = content.strip()
        else:
            text = ""
        if role in ("user", "human", "assistant", "model") and text:
            speaker = "User" if role in ("user", "human") else "Assistant"
            turns.append((speaker, scrub_secrets(text)))

    if not turns:
        return None

    norm_scope = normalize_scope(scope)
    dom_rel = sanitize_domain_subpath(domain)
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    slug = re.sub(r"[^a-zA-Z0-9_-]+", "-", (session_label or src.parent.name or src.stem)).strip("-")[:64] or "session"
    out_path = local_root / norm_scope / dom_rel / month / f"{slug}.md"
    out_path.parent.mkdir(parents=True, exist_ok=True)

    md_lines = [f"# Session Transcript — {slug}", ""]
    for idx, (speaker, body) in enumerate(turns, start=1):
        md_lines.append(f"## Turn {idx} ({speaker})")
        md_lines.append("")
        md_lines.append(body)
        md_lines.append("")

    out_path.write_text("\n".join(md_lines), encoding="utf-8")
    return out_path
