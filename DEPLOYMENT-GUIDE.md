# Mnemo (Portable AI Memory) — Deployment & Agent Setup Guide

A self-hosted, user-owned, Obsidian-readable memory service shared across AI coding agents and harnesses (Codex, Antigravity, Claude Desktop, Cursor, etc.) over **MCP (Model Context Protocol)** and localhost HTTP.

> **For AI Agents helping a user deploy this repo:** Follow the steps below verbatim. Never hardcode or commit bearer tokens, private SSH keys, personal IPs, or vault contents into Git.

---

## 1. Architecture at a Glance

- **Durable storage:** Plain Obsidian-compatible Markdown files with YAML frontmatter in `<DATA_ROOT>/vault/`, plus immutable JSON event logs in `<DATA_ROOT>/records/`.
- **Search & Retrieval Catalog:** Rebuildable SQLite WAL + FTS5 index (`<DATA_ROOT>/runtime/memory.sqlite3`) with a two-stage, scope-first retrieval path (`open_context` -> `catalog_page` / `search_memory` -> `read_page` / `read_records`).
- **Scope isolation:** Every client bearer token is bound to explicit scopes (e.g., `["*"]` for owner, `["shared", "work"]` for work-only, `["shared", "personal"]` for personal). Scopes are enforced in SQL before counting, ranking, or excerpting.
- **No external AI required:** Consolidation and catalog generation run 100% locally and deterministically by default (optional Gemini consolidation can be configured separately).

---

## 2. Prerequisites

- **Python 3.11+** (tested on Python 3.11–3.14 on Linux; works on macOS and Windows)
- `git`
- For remote host deployment: a Linux machine reachable over OpenSSH with key-based auth (`BatchMode=yes`), `systemd --user` (optional, for background service + daily backups)

---

## 3. Option A — Quick Local Setup (Single Machine)

### 3.1 Clone & install

```bash
git clone https://github.com/piyushs-05/AI-Memory.git
cd AI-Memory
python3 -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

### 3.2 Run the test suite

```bash
pytest -q
```

### 3.3 Initialize your memory home & create scoped tokens

Pick a data directory **outside** the Git repository (e.g. `~/memory-home`):

```bash
export AI_MEMORY_HOME="$HOME/memory-home"
export AI_MEMORY_TIMEZONE="Asia/Kolkata"   # Set your IANA timezone

# Initialize vault, schemas, and default areas (Shared, Work, Personal)
ai-memory init-vault --data-root "$AI_MEMORY_HOME"

# Create scoped client tokens (store each printed token securely; it is shown once)
ai-memory create-token --data-root "$AI_MEMORY_HOME" --label owner --scopes "*" --allow-forget
ai-memory create-token --data-root "$AI_MEMORY_HOME" --label work --scopes shared,work
ai-memory create-token --data-root "$AI_MEMORY_HOME" --label personal --scopes shared,personal
```

Save each plaintext token outside the vault and repository with restricted permissions (`chmod 600`), e.g.:

```bash
mkdir -p ~/.config/ai-memory/clients && chmod 700 ~/.config/ai-memory/clients
# Put only the raw token string into each file:
# ~/.config/ai-memory/clients/owner.token
# ~/.config/ai-memory/clients/work.token
# ~/.config/ai-memory/clients/personal.token
chmod 600 ~/.config/ai-memory/clients/*.token
```

### 3.4 Start the local service

```bash
ai-memory serve --data-root "$AI_MEMORY_HOME" --host 127.0.0.1 --port 8765
```

Verify health:

```bash
curl -fsS http://127.0.0.1:8765/health
```

---

## 4. Option B — Remote Linux Host + Immutable Releases (Recommended)

This setup runs `ai-memory.service` on a dedicated Linux machine (mini-PC, home server, or VPS on Tailscale/LAN) bound strictly to `127.0.0.1:8765`, and connects desktop AI agents over an **SSH stdio MCP bridge** without exposing any network port.

### 4.1 One-time SSH setup (on your client laptop/desktop)

Generate a dedicated SSH key and configure an SSH alias in `~/.ssh/config`:

```sshconfig
Host my-memory-host
    HostName <YOUR_HOST_IP_OR_TAILSCALE_NAME>
    User <YOUR_LINUX_USER>
    IdentityFile ~/.ssh/my_memory_ed25519
    IdentitiesOnly yes
    BatchMode yes
```

Test non-interactive login:

```bash
ssh -o BatchMode=yes my-memory-host 'echo ok'
```

### 4.2 One-time Python venv on the Linux host

```bash
ssh my-memory-host '
  mkdir -p ~/Projects/ai-memory &&
  python3 -m venv ~/Projects/ai-memory/.venv &&
  ~/Projects/ai-memory/.venv/bin/pip install --upgrade pip pyyaml jsonschema pytest
'
```

### 4.3 Deploy an immutable release from Windows (PowerShell)

The deployment script packages the repository, uploads it, runs the full `pytest` suite in an isolated temp directory, creates a pre-deploy backup, activates the immutable versioned release under `~/.local/share/ai-memory/releases/<sha>`, restarts `ai-memory.service`, verifies a backup restore, and copies the verified backup locally:

```powershell
# Preflight test only (does not touch the live service):
.\scripts\deploy-remote.ps1 -RemoteHost my-memory-host -CheckOnly

# Full immutable deployment + verified backup:
.\scripts\deploy-remote.ps1 -RemoteHost my-memory-host
```

> **macOS / Linux clients:** Package `src schemas bootstrap tests scripts pyproject.toml AI-Memory-System-Design.md` into a `.tgz`, copy it and `scripts/deploy_host.py` to `/tmp/` on the host, and run:
> ```bash
> ~/Projects/ai-memory/.venv/bin/python /tmp/deploy_host.py \
>   --bundle /tmp/release.tgz --sha256 <SHA256> \
>   --python ~/Projects/ai-memory/.venv/bin/python \
>   --prefix ~/.local/share/ai-memory \
>   --data-root ~/memory-home
> ```

### 4.4 Enable boot startup & inspect service

```bash
ssh my-memory-host 'loginctl enable-linger "$USER"'
ssh my-memory-host 'systemctl --user status ai-memory.service --no-pager'
ssh my-memory-host 'systemctl --user list-timers ai-memory-backup.timer --all'
ssh my-memory-host 'curl -fsS http://127.0.0.1:8765/health'
```

---

## 5. Connecting AI Harnesses & Agents (MCP)

Choose **one** scope profile per harness (`owner`, `work`, or `personal`).

### 5.1 Remote Linux host via SSH stdio bridge

Add this server entry to your MCP client config (e.g. Codex, Antigravity, Claude Desktop, Cursor):

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "ssh",
      "args": [
        "-o",
        "BatchMode=yes",
        "my-memory-host",
        "/home/<YOUR_LINUX_USER>/Projects/ai-memory/.venv/bin/python",
        "/home/<YOUR_LINUX_USER>/.local/share/ai-memory/current/scripts/mcp_client.py",
        "--profile",
        "owner"
      ]
    }
  }
}
```

- Replace `owner` with `work` for a work-only agent (`shared` + `work` scopes) or `personal` for a personal-only agent (`shared` + `personal` scopes).
- Tokens stay on the Linux host in `~/.config/ai-memory/clients/<profile>.token` and are never placed in client JSON files.

### 5.2 Local single-machine stdio bridge

If the service is running locally on `127.0.0.1:8765`:

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "/path/to/AI-Memory/.venv/bin/python",
      "args": [
        "/path/to/AI-Memory/scripts/mcp_client.py",
        "--profile",
        "owner",
        "--port",
        "8765"
      ]
    }
  }
}
```

> After deploying a new release that adds MCP tools, reload/restart your MCP client so it refreshes `tools/list`.

---

## 6. Agent Operating Contract (Compact Startup, Grounded Answers & Sourced Writes)

All connected agents should follow this protocol:

1. **Compact startup map (`open_context`)**: Call `open_context(purpose=...)` first. It defaults to `detail_level="compact"` (`bootstrap_version: 2`, `<= 8,000` bytes, `current_focus`, bounded tasks, and up to 8 catalog entries + `next_cursor`). Pass `detail_level="expanded"` only when legacy startup density (`30` entries / `16,000` bytes, `recent_memories`, `profile_excerpt`) is needed.
2. **Local-first answers & discovery (`answer_memory` / `catalog_page` / `search_memory`)**: Call `answer_memory(context_id, query)` for concise, cited answers over authorized scopes (defaults to zero-network `provider="local"`). Use `catalog_page` or `search_memory` for broader discovery. Do **not** recursively call `vault_list` for routine discovery.
3. **Selective full reads (`read_page` / `read_records` / `read_document`)**: Fetch full Markdown bodies only for selected relevant IDs (up to 10 IDs in one `read_records` batch) and use `read_document(document_id, page/cursor, max_chars)` for bounded extracted document text.
4. **Sourced writes (`start_session` -> `append_events` -> `create_*`/`update_*` -> `end_session`)**:
   - Start a session and append the verbatim user message (`speaker: "user"`).
   - Cite the returned `evt_*` ID in `sources` on every `create_memory` / `create_task`.
   - Use `type: "state"` for temporary experiments/activities, never lasting `preference`.
   - Pass a unique `idempotency_key` on every mutating call.
   - Always call `end_session(session_id=...)` to close the session and run consolidation.
5. **Idempotent local Markdown sync (`sync_document`)**: For local LSTM-style Markdown folders, use `sync_document` keyed by stable `(scope_id, source_key)` with `idempotency_key="sync:<source_key>:<sha256>"` so unchanged files are no-ops and edits preserve revision history.

---

## 6.1 Optional Query Answering, Telemetry, Tool Profiles & LSTM Skill

### Optional Gemini Query Answering (Disabled by Default)
`answer_memory` defaults to `provider="local"` (zero network calls). To opt specific non-wildcard scopes into `provider="gemini"`, configure these environment variables separately from consolidation (`AI_MEMORY_EXTERNAL_SCOPES` is **never** reused):

```bash
export AI_MEMORY_GEMINI_ANSWER_SCOPES="shared"                  # Explicit non-wildcard scopes only; defaults empty
export AI_MEMORY_GEMINI_ANSWER_MODEL="gemini-2.5-flash"         # Explicit model ID
export AI_MEMORY_GEMINI_ANSWER_KEY_FILE="$HOME/.config/ai-memory/gemini.key"  # chmod 600, outside data_root & repo
```

- Every selected evidence chunk's `scope_id` is checked against `AI_MEMORY_GEMINI_ANSWER_SCOPES` before any external call; unapproved scopes fail closed (`external_processing_not_allowed`).
- Any transport error or citation-validation failure automatically falls back to the local extractive answer without leaking secrets.

### Privacy-Safe Telemetry & Synthetic Benchmark
- All dispatched calls record metadata-only rows in SQLite `operation_metrics` (no query text, answers, titles, snippets, or secrets). Retention defaults to 30 days (`AI_MEMORY_METRICS_RETENTION_DAYS`).
- Owner clients (`"*"` scope) can inspect aggregates and trigger compaction via `usage_metrics(context_id, interval="day", run_compaction=true)`.
- Compare retrieval profile sizes and latencies on synthetic data without touching personal memory:
  ```bash
  python scripts/benchmark_retrieval.py
  ```

### MCP Tool Profiles
Set `AI_MEMORY_MCP_TOOL_PROFILE=everyday` to expose the 16 everyday retrieval/capture/sync tools in `tools/list`, or keep the default `full` (`admin`) profile exposing all 29 tools. Authorization is always enforced server-side regardless of profile.

### Mnemo Portable Skill (`skills/mnemo/`)
Copy or symlink `skills/mnemo` into your harness's skills directory (e.g. `~/.gemini/config/skills/mnemo` for Antigravity or `~/.agents/skills/mnemo` for Codex/Cursor). See `skills/mnemo/SKILL.md` and `skills/mnemo/references/client-setup.md`. Local capture defaults to `~/Documents/<domain>/` (never scanning unrelated sibling files in `~/Documents`) and `sync_mode: manual`, syncing cleanly with `ai-memory` via `sync_document` whenever MCP is available.

---

## 7. Smoke Test Prompt for New Users

After connecting an agent, test with:

> Use ai-memory. Call `open_context` first, inspect the catalog, and report my permitted scopes, counts, and any active tasks or current focus records. Do not modify any files.

---

## 8. Backups, Rebuild & Rollback

- **Manual backup on host:**
  ```bash
  ~/Projects/ai-memory/.venv/bin/python ~/.local/share/ai-memory/current/scripts/backup_memory.py \
    --data-root ~/memory-home --dest ~/.local/share/ai-memory/backups --verify
  ```
- **Rebuild SQLite index from Markdown only** (non-destructive, zero external AI):
  ```bash
  ai-memory rebuild-index --data-root ~/memory-home
  ```
- **Rollback to a previous immutable release:**
  ```bash
  ls -lt ~/.local/share/ai-memory/releases
  ln -sfn ~/.local/share/ai-memory/releases/<PREVIOUS_RELEASE> ~/.local/share/ai-memory/current
  systemctl --user restart ai-memory.service
  curl -fsS http://127.0.0.1:8765/health
  ```

---

## 9. Deterministic Sync v2 (`mnemo-sync`, Optional / Feature-Flagged)

Sync v2 replaces LLM-in-the-loop file uploads with a deterministic local Python client (`mnemo-sync`) communicating over a constrained SSH JSON-lines bridge (`scripts/sync_bridge.py`) to loopback `/v2/sync/{hello,plan,apply,receipts,status}` with batched `synchronous=FULL` journaling (`records/sync-journal.sqlite3`) and inline UTF-8 extraction for small Markdown/text files (`<= 256 KiB`).

- **Server feature flags (off by default):** set `AI_MEMORY_SYNC_V2_ENABLED=1` and `AI_MEMORY_SYNC_V2_BATCH_ENABLED=1` in the `ai-memory.service` environment to enable `/v2/sync/*`.
- **Client CLI commands:**
  - `mnemo-sync enroll --root <dir> --scope-id personal --transport-kind ssh_bridge --host-alias <alias> --profile <profile>`
  - `mnemo-sync run --once` / `mnemo-sync daemon --interval 300`
  - `mnemo-sync status --json` / `mnemo-sync doctor` / `mnemo-sync pause --domain <id>` / `mnemo-sync resume --domain <id>` / `mnemo-sync resolve --operation <id>`
- **Per-user background installers (explicit opt-in):**
  - Windows Task Scheduler: `.\scripts\install-sync-client.ps1 -Action install|status|uninstall`
  - Linux systemd user service: `python3 scripts/install_sync_client.py install|status|uninstall`

