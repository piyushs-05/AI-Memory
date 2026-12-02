---
name: mnemo
description: >-
  Mnemo v2 — zero-overhead persistent cross-agent memory skill (Git-synced Original
  Markdown under ~/Documents/Mnemo/<scope>/<domain>/ + Hybrid Vector/BM25 RAG).
  Load when the user asks to recall past context, save project/personal notes,
  maintain domain memory (fitness, career, projects), or sync files/conversations
  to Mnemo / ghostshell.
---

# Mnemo v2 — Zero-Overhead Cross-Agent Memory Skill

Mnemo stores plain, human-readable Original Markdown in `~/Documents/Mnemo/<scope>/<domain>/` (`personal`, `work`, `shared`), syncs bi-directionally via native Git-over-SSH in ~350 ms, and indexes every heading section into a Hybrid Vector + BM25 RAG engine on the memory host.

## Core Golden Rule: One Tool Call, Zero Plumbing

**NEVER read files just to base64-encode or paste their contents into MCP arguments.** All file transfer, Git commits, chunking, and embedding happen outside the LLM in local/server native code.

You have **4 MCP tools** (under the `ai-memory` / `mnemo` server):

1. **`mnemo_search(query, scope?, domain?, top_k=6)`** — Call FIRST when answering questions about the user's projects, plans, preferences, or past sessions. Uses Hybrid Semantic Vector + BM25 RRF search and returns ranked snippets with exact `path`, `heading_path`, and `lines`.
2. **`mnemo_read(path, heading?, start_line?, end_line?)`** — Read the untouched original Markdown file (or a single `# Heading` section) when a search snippet needs full context.
3. **`mnemo_remember(note, domain, scope?, kind?, title?)`** — One-call save! Appends a timestamped Markdown entry (`decision`, `state`, `fact`, `preference`, `task`, `summary`, or `note`) to `~/Documents/Mnemo/<scope>/<domain>/memory.md`, scrubs any accidental secrets, and Git-pushes + indexes automatically.
4. **`mnemo_sync(source_path?, domain?, scope?)`** — One-call folder sync!
   - Omit arguments (`mnemo_sync({})`) to bi-directionally pull & push all edits in `~/Documents/Mnemo/`.
   - Pass `source_path` + `domain` (e.g. `mnemo_sync({"source_path": "/path/to/ops-control-plane/plan", "domain": "ops-control-plane", "scope": "personal"})`) to copy external project docs/notes into `~/Documents/Mnemo/<scope>/<domain>/`, commit, push, and index on the server in one ~350 ms call.

## Local Folder Layout (`~/Documents/Mnemo/`)

When maintaining rich structured notes directly on disk for a long-running domain (such as `fitness-agent`, `career-agent`, or an engineering project), edit files directly inside `~/Documents/Mnemo/<scope>/<domain>/` and then call `mnemo_sync({"scope": "<scope>"})` **once** at the end of your turn:

```text
~/Documents/Mnemo/<scope>/<domain>/
├── memory.md                 # Quick atomic decisions, states, and check-ins
├── state/
│   ├── cell_state.md         # Durable facts, long-term goals, constraints, milestones
│   └── hidden_state.md       # Current phase, active priorities, temporary state/blockers
├── plans/
│   └── <topic>.md            # Accepted plans + clearly labeled "## Draft Proposals"
├── logs/
│   └── YYYY-MM.md            # Append-only dated progress logs
└── archive/
    └── forget_gate.md        # Superseded assumptions & distilled lessons
```

## Guardrails

- **No schema prison:** Plain Markdown files work with or without YAML frontmatter.
- **Draft vs. Accepted:** Keep assistant suggestions labeled `[Draft proposal]` until the user explicitly accepts them.
- **Strict folder boundary:** Never scan `~` or unrelated files in `~/Documents` outside `~/Documents/Mnemo/` unless the user explicitly specifies a `source_path` to import.
- **No secrets:** Never write API keys, bearer tokens, passwords, or private keys into Markdown notes.

## References & Templates

- Folder layout: [references/file-layout.md](./references/file-layout.md)
- Capture & distillation guide: [references/capture-and-update.md](./references/capture-and-update.md)
- Git sync & conflict handling: [references/sync-and-recovery.md](./references/sync-and-recovery.md)
- Client setup & hooks: [references/client-setup.md](./references/client-setup.md)
- Optional starter templates: `templates/` (`cell_state.md`, `hidden_state.md`, `monthly_log.md`, `plan.md`, `forget_gate.md`)
