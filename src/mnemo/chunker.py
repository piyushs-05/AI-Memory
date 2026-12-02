"""Heading-aware Markdown/text/PDF chunker with optional frontmatter and exact line ranges."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any

import yaml

INDEXABLE_TEXT_EXTS = frozenset({".md", ".markdown", ".txt", ".json", ".yaml", ".yml", ".csv", ".toml"})
INDEXABLE_EXTS = INDEXABLE_TEXT_EXTS | {".pdf"}

MAX_CHUNK_CHARS = 1_800
OVERLAP_LINES = 3
_HEADING_RE = re.compile(r"^(#{1,4})\s+(.+?)\s*$")


@dataclass(frozen=True)
class Chunk:
    chunk_index: int
    heading_path: str
    start_line: int
    end_line: int
    text: str
    embed_input: str
    embed_sha256: str


def parse_optional_frontmatter(raw_text: str) -> tuple[dict[str, Any], str, int]:
    """
    Parse optional YAML frontmatter without ever failing on plain or malformed Markdown.
    Returns (metadata_dict, body_text, body_start_line_1based).
    """
    if not raw_text.startswith("---\n") and not raw_text.startswith("---\r\n"):
        return {}, raw_text, 1
    lines = raw_text.splitlines(keepends=True)
    end_idx: int | None = None
    for idx in range(1, min(len(lines), 120)):
        if lines[idx].strip() == "---":
            end_idx = idx
            break
    if end_idx is None:
        return {}, raw_text, 1
    yaml_block = "".join(lines[1:end_idx])
    try:
        parsed = yaml.safe_load(yaml_block)
        meta = parsed if isinstance(parsed, dict) else {}
    except Exception:
        meta = {}
    body = "".join(lines[end_idx + 1 :])
    return meta, body, end_idx + 2


def extract_title_and_tags(rel_path: str, raw_text: str) -> tuple[str, list[str]]:
    meta, body, _ = parse_optional_frontmatter(raw_text)
    title = ""
    if isinstance(meta.get("title"), str) and meta["title"].strip():
        title = meta["title"].strip()
    else:
        for line in body.splitlines():
            m = _HEADING_RE.match(line.strip())
            if m and len(m.group(1)) == 1:
                title = m.group(2).strip()
                break
    if not title:
        title = Path(rel_path).stem.replace("-", " ").replace("_", " ").strip() or rel_path

    raw_tags = meta.get("tags")
    tags: list[str] = []
    if isinstance(raw_tags, str):
        tags = [t.strip().lstrip("#").lower() for t in raw_tags.split(",") if t.strip()]
    elif isinstance(raw_tags, list):
        tags = [str(t).strip().lstrip("#").lower() for t in raw_tags if str(t).strip()]
    return title[:240], tags[:16]


def chunk_markdown_text(*, scope: str, rel_path: str, raw_text: str) -> list[Chunk]:
    """Split Markdown/text by heading hierarchy with exact 1-based line numbers and size bounds."""
    if not raw_text.strip():
        return []

    meta, body, body_start_line = parse_optional_frontmatter(raw_text)
    doc_label = f"{scope}/{rel_path}"
    if isinstance(meta.get("title"), str) and meta["title"].strip():
        doc_label = f"{doc_label} ({meta['title'].strip()})"

    lines = body.splitlines()
    if not lines:
        return []

    sections: list[tuple[str, int, int, list[str]]] = []
    heading_stack: list[tuple[int, str]] = []
    cur_lines: list[str] = []
    cur_start = body_start_line
    cur_breadcrumb = doc_label

    for offset, line in enumerate(lines):
        line_no = body_start_line + offset
        m = _HEADING_RE.match(line)
        if m:
            if any(s.strip() and not _HEADING_RE.match(s.strip()) for s in cur_lines):
                sections.append((cur_breadcrumb, cur_start, line_no - 1, cur_lines))
            level = len(m.group(1))
            htext = m.group(2).strip()
            while heading_stack and heading_stack[-1][0] >= level:
                heading_stack.pop()
            heading_stack.append((level, htext))
            trail = " > ".join(h for _, h in heading_stack)
            cur_breadcrumb = f"{doc_label} > {trail}" if trail else doc_label
            cur_lines = [line]
            cur_start = line_no
        else:
            cur_lines.append(line)

    if any(s.strip() and not _HEADING_RE.match(s.strip()) for s in cur_lines):
        sections.append((cur_breadcrumb, cur_start, body_start_line + len(lines) - 1, cur_lines))
    elif not sections and any(s.strip() for s in lines):
        sections.append((cur_breadcrumb, body_start_line, body_start_line + len(lines) - 1, lines))

    chunks: list[Chunk] = []
    for breadcrumb, sec_start, _sec_end, sec_lines in sections:
        sub_slices = _split_large_section(sec_lines, sec_start)
        for s_line, e_line, sub_text in sub_slices:
            cleaned = sub_text.strip()
            if not cleaned:
                continue
            embed_input = f"[{breadcrumb}]\n{cleaned}"
            digest = hashlib.sha256(embed_input.encode("utf-8")).hexdigest()
            chunks.append(
                Chunk(
                    chunk_index=len(chunks),
                    heading_path=breadcrumb,
                    start_line=s_line,
                    end_line=e_line,
                    text=cleaned,
                    embed_input=embed_input,
                    embed_sha256=digest,
                )
            )
    return chunks


def _split_large_section(sec_lines: list[str], start_line: int) -> list[tuple[int, int, str]]:
    joined = "\n".join(sec_lines)
    if len(joined) <= MAX_CHUNK_CHARS:
        return [(start_line, start_line + len(sec_lines) - 1, joined)]

    out: list[tuple[int, int, str]] = []
    idx = 0
    n = len(sec_lines)
    while idx < n:
        buf: list[str] = []
        chars = 0
        chunk_start = start_line + idx
        end_idx = idx
        while end_idx < n:
            line = sec_lines[end_idx]
            add_len = len(line) + (1 if buf else 0)
            if buf and chars + add_len > MAX_CHUNK_CHARS:
                break
            buf.append(line)
            chars += add_len
            end_idx += 1
        out.append((chunk_start, start_line + end_idx - 1, "\n".join(buf)))
        if end_idx >= n:
            break
        idx = max(idx + 1, end_idx - OVERLAP_LINES)
    return out


def extract_pdf_chunks(*, scope: str, rel_path: str, pdf_path: Path) -> tuple[str, list[Chunk]]:
    """Extract page-level chunks from a PDF via pdftotext if available."""
    title = pdf_path.stem.replace("-", " ").replace("_", " ").strip() or rel_path
    pdftotext = shutil.which("pdftotext")
    if not pdftotext:
        return title, []
    try:
        proc = subprocess.run(
            [pdftotext, "-enc", "UTF-8", str(pdf_path), "-"],
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
    except Exception:
        return title, []
    if proc.returncode != 0 or not proc.stdout.strip():
        return title, []

    chunks: list[Chunk] = []
    for page_no, raw_page in enumerate(proc.stdout.split("\f"), start=1):
        text = raw_page.strip()
        if not text:
            continue
        page_lines = text.splitlines()
        breadcrumb = f"{scope}/{rel_path} > Page {page_no}"
        for s_line, e_line, sub_text in _split_large_section(page_lines, 1):
            cleaned = sub_text.strip()
            if not cleaned:
                continue
            embed_input = f"[{breadcrumb}]\n{cleaned}"
            digest = hashlib.sha256(embed_input.encode("utf-8")).hexdigest()
            chunks.append(
                Chunk(
                    chunk_index=len(chunks),
                    heading_path=breadcrumb,
                    start_line=s_line,
                    end_line=e_line,
                    text=cleaned,
                    embed_input=embed_input,
                    embed_sha256=digest,
                )
            )
    return title, chunks


def read_markdown_section(raw_text: str, heading: str | None = None, max_chars: int = 12_000) -> dict[str, Any]:
    """Return full Markdown file or isolate a specific `# Heading` subtree."""
    if not heading or not heading.strip():
        sliced = raw_text[:max_chars]
        return {"content": sliced, "start_line": 1, "end_line": len(sliced.splitlines()), "truncated": len(raw_text) > max_chars}

    needle = heading.strip().lstrip("#").strip().lower()
    lines = raw_text.splitlines()
    match_start: int | None = None
    match_level = 0
    match_end = len(lines)

    for idx, line in enumerate(lines):
        m = _HEADING_RE.match(line)
        if not m:
            continue
        lvl = len(m.group(1))
        htitle = m.group(2).strip().lower()
        if match_start is None:
            if needle in htitle:
                match_start = idx
                match_level = lvl
        else:
            if lvl <= match_level:
                match_end = idx
                break

    if match_start is None:
        sliced = raw_text[:max_chars]
        return {
            "content": sliced,
            "start_line": 1,
            "end_line": len(sliced.splitlines()),
            "truncated": len(raw_text) > max_chars,
            "heading_matched": False,
        }

    section_text = "\n".join(lines[match_start:match_end])
    sliced = section_text[:max_chars]
    return {
        "content": sliced,
        "start_line": match_start + 1,
        "end_line": match_end,
        "truncated": len(section_text) > max_chars,
        "heading_matched": True,
    }
