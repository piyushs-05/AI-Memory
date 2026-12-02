# Capture & Distillation Rules

- **Quick single facts, decisions, preferences, or status updates:** Call `mnemo_remember(note=..., domain=..., scope=..., kind=...)`. It writes to `memory.md` and syncs in one step.
- **Importing project plans / architecture docs:** Call `mnemo_sync(source_path="/path/to/docs", domain="<project>", scope="personal")`. Do **not** read and re-emit file contents through tool calls.
- **Rich multi-file LSTM domains (`fitness-agent`, `career-agent`, etc.):**
  - `state/cell_state.md`: stable facts, long-term goals, durable constraints.
  - `state/hidden_state.md`: current phase, temporary state/experiments, near-term priorities.
  - `plans/<topic>.md`: accepted plans; keep unconfirmed ideas under `## Draft Proposals`.
  - `logs/YYYY-MM.md`: append-only dated check-ins.
  - Edit the needed Markdown file(s) directly on disk, then call `mnemo_sync({"scope": "personal"})` **once** at the end of your turn.
