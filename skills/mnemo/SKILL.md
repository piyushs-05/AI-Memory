---
name: mnemo
description: >-
  Mnemo — persistent cross-agent memory skill. Maintains structured local Markdown
  memory folders under ~/Documents/<domain>/ (cell_state, hidden_state, plans,
  monthly logs, forget_gate) and idempotently syncs changed files into the
  ai-memory MCP server via sync_document. Load when the user asks to use Mnemo,
  track long-running personal/project context, maintain local domain memory notes,
  or sync conversation context across AI agents and machines.
---

# Mnemo — Persistent Cross-Agent Memory Skill

Maintain a human-readable, local structured Markdown memory folder under `~/Documents/<domain>/` and synchronize changed files into your scoped **Mnemo (`ai-memory`)** MCP server without duplicating records, overwriting user text, or leaking secrets.

## Settings Contract

Every tracked domain stores all of its LSTM documents inside a dedicated domain folder under **that machine's `~/Documents`** by default (`$HOME/Documents/<domain>/` on Linux/macOS, `%USERPROFILE%\Documents\<domain>\` on Windows — e.g., `~/Documents/fitness-agent/`, `~/Documents/career-agent/`):

```yaml
memory_root: "~/Documents"            # Default root on the current machine (override if user picks another)
domain: "fitness-agent"               # Dedicated domain subfolder under memory_root (e.g. fitness-agent, career-agent)
scope_id: "personal"                  # Target AI Memory scope (must match credential permissions)
sync_mode: "manual"                   # manual (default) | auto_on_checkpoint
checkpoint: "end_of_session"          # end_of_session | explicit_sync_only
include_archived: false
```

- **Dedicated `~/Documents/<domain>/` convention:** Place all LSTM-managed documents (`README.md`, `state/cell_state.md`, `state/hidden_state.md`, `plans/*.md`, `logs/YYYY-MM.md`, `archive/forget_gate.md`, `.ai-memory-sync.json`) under `~/Documents/<domain>/` on whichever machine you are working on, so local notes remain portable, predictable, and usable offline.
- **Strict folder boundary (never scan sibling files):** Operate **strictly inside** `<memory_root>/<domain>/`. **NEVER scan `~` or arbitrary unrelated files/folders in `~/Documents`** (such as PDFs, resumes, or unrelated directories). Confirm the target `<domain>` folder name before creating a brand-new domain folder.
- **Sync with MCP when available:** Local persistence and remote sync work together cleanly. Whenever the `ai-memory` MCP server is connected and available, sync changed files from `~/Documents/<domain>/` into the matching `scope_id` via `sync_document` (on user sync request or opted-in `auto_on_checkpoint`). If `ai-memory` MCP is unavailable or offline on the current machine, keep all updates safely in `~/Documents/<domain>/` and sync them cleanly next time MCP is reachable using the same deterministic `idempotency_key`.
- **No secrets in local files:** Never store bearer tokens, API keys, passwords, or private SSH keys in any Markdown file or in `.ai-memory-sync.json`.

## Per-Turn Decision Procedure

On every turn where this skill is active:

1. **Classify the message:** Identify durable facts/constraints, goals/preferences, accepted decisions, temporary state/symptoms/experiments, tasks, dated progress/log events, or no memory-worthy content.
2. **Separate user truth from agent suggestions:**
   - Explicit user statements may be recorded as sourced user facts/decisions/tasks.
   - Assistant suggestions and unconfirmed plans **must** remain under a `Draft proposal` section until explicitly accepted by the user.
   - Mark uncertain or inferred statements explicitly as inferred/uncertain.
3. **Log first (append-only):** Append the original dated event to `logs/YYYY-MM.md` with date/time and source reference (e.g., `evt_*` if captured via MCP, or session/turn timestamp).
4. **Distill selectively into the right LSTM file** (see [references/capture-and-update.md](./references/capture-and-update.md)):
   - `state/cell_state.md` — **stable, sourced facts, goals, durable constraints, milestones** only.
   - `state/hidden_state.md` — **current phase, latest status, temporary activities/symptoms, near-term priorities, active risks**.
   - `plans/<topic>.md` — **accepted plans**; keep unaccepted suggestions in a clearly labeled `Draft proposal` section.
   - `archive/forget_gate.md` — **compact lessons learned and superseded phase notes**; never silently erase source logs.
   - Preserve user-authored prose and edit only the relevant section.
5. **Handle corrections transparently:** When the user corrects a prior fact or plan, update the active summary, preserve the original log entry, and record the correction/supersession note (never silently rewrite history).
6. **Retrieve efficiently from AI Memory:**
   - Call `open_context` (default `compact`) once at session start.
   - Prefer `answer_memory(query)` for concise cited answers, `search_memory` / `catalog_page` for discovery, and `read_page` / `read_document` only for selected relevant IDs.
7. **Sync only changed files at checkpoint:**
   - Only sync when the user explicitly requests a sync, or when `sync_mode: auto_on_checkpoint` is opted in for this exact `(memory_root, domain, scope_id)`.
   - **Preferred (Sync v2, when domain is enrolled in `mnemo-sync`):** Delegate file transfer out of model context by running `mnemo-sync run --once --domain <domain_id>` (or check `mnemo-sync status --json`). Never generate base64 payloads or duplicate the transfer loop in model context when `mnemo-sync` is enrolled.
   - **Fallback (v1 MCP `sync_document`, when Sync v2 is not enrolled):** Hash candidate Markdown files, compare against `.ai-memory-sync.json`, and send **only changed files** via `sync_document` with `idempotency_key: "sync:<source_key>:<sha256>"`.
   - Emit a compact per-file or domain status report showing `created` / `updated` / `unchanged` / `conflict` / `error`, remote `document_id`, and `write_version` / `revision`.

## Failure, Conflict & Deletion Guardrails

- **MCP unreachable:** Keep local Markdown edits intact, report unsynced files, and retry later with the exact same `idempotency_key`.
- **Extraction pending/failed:** Do not re-upload an unchanged file while `extraction_status` is `pending`; surface extraction status clearly.
- **Revision conflict:** Use `if_match_revision` when updating a previously synced file; if the server has a newer revision, stop and report conflict metadata rather than overwriting silently.
- **Local deletion / rename:** Never auto-delete or auto-forget remote documents when a local file is removed or renamed. Report it and require an explicit user-authorized `archive_record` or `forget_record`.
- **Scope mismatch:** Fail closed. Never automatically retry under `shared` or `owner`.

## References & Templates

- File layout & roles: [references/file-layout.md](./references/file-layout.md)
- Capture, distillation & correction rules: [references/capture-and-update.md](./references/capture-and-update.md)
- Sync protocol, manifest & recovery: [references/sync-and-recovery.md](./references/sync-and-recovery.md)
- Client installation & MCP setup: [references/client-setup.md](./references/client-setup.md)
- Starter templates: [templates/cell_state.md](./templates/cell_state.md), [templates/hidden_state.md](./templates/hidden_state.md), [templates/monthly_log.md](./templates/monthly_log.md), [templates/plan.md](./templates/plan.md), [templates/forget_gate.md](./templates/forget_gate.md)
- Deterministic manifest & payload helper: [scripts/sync_manifest.py](./scripts/sync_manifest.py)
