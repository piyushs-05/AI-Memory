# Sync Protocol, Manifest & Recovery

## Overview

Sync transfers **only changed files** from `<memory_root>/<domain>/` into the configured AI Memory `scope_id`.

### Preferred: Sync v2 (`mnemo-sync`, out-of-model deterministic transfer)

When a domain is enrolled in `mnemo-sync` and Sync v2 is enabled on the server (`AI_MEMORY_SYNC_V2_ENABLED=1`):
- Run `mnemo-sync run --once --domain <domain_id>` to trigger an upload pass, or `mnemo-sync status --json` to inspect compact queue counts (`<= 2 KiB`, zero file bytes in model context).
- `mnemo-sync` owns hashing, WAL + `synchronous=FULL` queueing, CAS (`write_version`), batched commits, inline UTF-8 extraction (`<= 256 KiB`), and retries. Do not generate base64 or re-implement upload loops in the LLM.

### Fallback: v1 MCP `sync_document` (when Sync v2 is not enrolled)

Uses the MCP `sync_document` tool for changed Markdown files:

```text
conversation turn
  -> append dated event to logs/YYYY-MM.md
  -> update hidden_state / plans / cell_state / forget_gate only as appropriate
  -> at manual sync or opted-in checkpoint:
       1. Hash Markdown files under <memory_root>/<domain>/
       2. Diff against .ai-memory-sync.json
       3. For each changed file, call sync_document with:
            source_key = "<domain>/<relative_posix_path>"
            idempotency_key = "sync:<source_key>:<sha256>"
            mode = "if_match_revision" (if prior revision known) else "create_or_update"
       4. Update .ai-memory-sync.json from authoritative server response
       5. Report per-file status (created / updated / unchanged / conflict / error)
```

## `sync_document` Contract

```json
{
  "context_id": "ctx_...",
  "idempotency_key": "sync:fitness/plans/training.md:<sha256>",
  "scope_id": "personal",
  "source_key": "fitness/plans/training.md",
  "original_filename": "training.md",
  "title": "fitness — plans/training.md",
  "folder": "Personal/Fitness/Documents",
  "media_type": "text/markdown",
  "sha256": "<lowercase hex sha256>",
  "content_base64": "<base64 encoded UTF-8 bytes>",
  "mode": "if_match_revision",
  "if_match_revision": 2
}
```

## Local Manifest (`.ai-memory-sync.json`)

```json
{
  "version": 1,
  "domain": "fitness",
  "scope_id": "personal",
  "sync_mode": "manual",
  "files": {
    "fitness/state/cell_state.md": {
      "sha256": "...",
      "document_id": "doc_...",
      "revision": 2,
      "extraction_status": "pending",
      "last_synced_at": "2026-12-01T10:00:00Z"
    }
  }
}
```

- **Cache, not authority:** If the manifest is lost or out of sync, the server's `(scope_id, source_key)` lookup and SHA-256 check remain authoritative.
- **No secrets:** Never store tokens, passwords, or absolute host credentials in `.ai-memory-sync.json`.

## Failure & Conflict Recovery

| Scenario | Required Behavior |
| :--- | :--- |
| **MCP unreachable / timeout** | Preserve all local file edits, report unsynced `source_key`s, and retry later with the exact same `idempotency_key`. |
| **Lost response after upload** | Retry with the exact same `idempotency_key` and identical payload; server returns the original receipt idempotently. |
| **Extraction `pending`** | Upload succeeded. Record returned `document_id` and `revision`; do **not** re-upload while unchanged. Note that extracted search is pending. |
| **Extraction `failed`** | Original bytes remain stored safely. Surface failure and allow bounded retry/reprocess without losing local edits. |
| **`document_revision_conflict`** | Server has a newer revision than `.ai-memory-sync.json`. **Stop and do not overwrite silently.** Inspect remote content via `read_document`, merge manually, and re-sync with the new `if_match_revision`. |
| **File renamed or deleted locally** | **Never auto-delete remotely.** New path syncs under a new `source_key`; report the orphaned old `document_id` and ask the user whether to call `archive_record` or `forget_record`. |
| **Scope mismatch / auth error** | Fail closed immediately. Never silently retry under `shared` or `owner`. |
