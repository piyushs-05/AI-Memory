# Git Sync & Conflict Recovery

1. **Bi-Directional Sync (`mnemo_sync`):**
   - Commits local changes in `~/Documents/Mnemo/<scope>/`, runs `git pull --rebase origin main`, pushes to the remote bare repo, and triggers incremental Hybrid RAG indexing (`sqlite-vec` + `FTS5`).
   - Typical latency for 1–20 Markdown files: **~300–450 ms** with **0 file tokens** in LLM context.
2. **Offline Resilience:**
   - If the remote host is unreachable, `mnemo_sync` still commits your changes locally in `~/Documents/Mnemo/<scope>/` and reports that the push is pending until you are back online.
3. **Zero-Data-Loss Divergent Line Conflicts:**
   - Different files or non-overlapping edits merge automatically via Git.
   - If two machines edited the exact same line concurrently, `mnemo_sync` preserves the local version alongside `origin/main` as `<name>.conflict-<hostname>-<timestamp>.md` and pushes both so neither edit is ever lost.
