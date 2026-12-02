# Mnemo v2 Folder Layout

All synced notes live as plain, Obsidian-compatible Markdown inside per-scope Git repositories under `~/Documents/Mnemo/`:

```text
~/Documents/Mnemo/
├── personal/                 # Syncs with <host>:~/mnemo/repos/personal.git
│   ├── PROFILE.md
│   ├── fitness-agent/
│   ├── career-agent/
│   ├── <project-domain>/
│   │   ├── memory.md
│   │   ├── state/{cell_state.md, hidden_state.md}
│   │   ├── plans/<topic>.md
│   │   ├── logs/YYYY-MM.md
│   │   └── archive/forget_gate.md
│   └── _sessions/YYYY-MM/    # Optional secret-scrubbed session transcripts
├── work/                     # Syncs with <host>:~/mnemo/repos/work.git
└── shared/                   # Syncs with <host>:~/mnemo/repos/shared.git
```

- **Any Markdown/text/PDF file works:** Files require zero frontmatter schemas. Optional YAML frontmatter (`title`, `tags`) is indexed automatically if present.
- **Strict scope separation:** Each top-level scope is an independent Git repository so a work-only machine only clones `work` and `shared`.
