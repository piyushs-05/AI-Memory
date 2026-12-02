# Mnemo v2 — Deployment & Multi-Machine Setup Guide

Mnemo v2 pairs **bare Git repositories over SSH** (`~/mnemo/repos/{personal,work,shared}.git`) with a **loopback Hybrid RAG server** (`127.0.0.1:8765` running `FastEmbed` `BAAI/bge-small-en-v1.5` + `sqlite-vec` + SQLite `FTS5`) on your dedicated Linux host (`ghostshell`), while running a lightweight **4-tool `mnemo mcp` client** locally on each laptop/desktop.

---

## 1. Host Setup (`ghostshell`)

### 1.1 Automated Deployment & v1 Migration

From your workstation (with passwordless SSH alias `ghostshell` configured in `~/.ssh/config`):

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"
.venv/bin/python scripts/deploy_ghostshell.py --ssh-host ghostshell
```

What `deploy_ghostshell.py` does automatically:
1. Uploads an immutable SHA-256-verified release to `~/.local/share/mnemo/releases/<sha20>` and swaps `~/.local/share/mnemo/current`.
2. Installs `fastembed`, `sqlite-vec`, `PyYAML`, and `pytest` into `~/Projects/ai-memory/.venv` and runs the test suite on the host.
3. Initializes `~/mnemo/repos/{personal,work,shared}.git` with POSIX `post-receive` hooks that check out `~/mnemo/vault/<scope>/` and trigger incremental RAG indexing on every `git push`.
4. Losslessly migrates any existing v1 `~/memory-home` vault records and client token hashes without modifying `~/memory-home`.
5. Pre-warms `BAAI/bge-small-en-v1.5` ONNX and indexes all chunks into `~/mnemo/runtime/mnemo.sqlite3`.
6. Updates & restarts `ai-memory.service` (`systemd --user`), updates `ai-memory-backup.service`, verifies `http://127.0.0.1:8765/health`, and writes a verified backup archive.

### 1.2 Managing Scoped Tokens on the Host

Tokens stay on the host in `~/.config/ai-memory/clients/<profile>.token` (or `~/.config/mnemo/clients/<profile>.token`, `chmod 600`) and are never placed in client MCP JSON files:

```bash
ssh ghostshell '~/Projects/ai-memory/.venv/bin/mnemo --data-root ~/mnemo create-token --label owner --scopes "*"'
ssh ghostshell '~/Projects/ai-memory/.venv/bin/mnemo --data-root ~/mnemo create-token --label work --scopes shared,work'
ssh ghostshell '~/Projects/ai-memory/.venv/bin/mnemo --data-root ~/mnemo create-token --label personal --scopes shared,personal'
```

---

## 2. Onboarding Any Client Machine (Linux / macOS / Windows)

### 2.1 Configure SSH Alias (`~/.ssh/config`)

```sshconfig
Host ghostshell
    HostName <GHOSTSHELL_LAN_OR_TAILSCALE_IP>
    User <YOUR_USER>
    IdentityFile ~/.ssh/ghostshell_ai_memory_ed25519
    IdentitiesOnly yes
    BatchMode yes
```

### 2.2 Install Lightweight Client & Clone Scopes

Note: Client machines only need `PyYAML` and `git` — all ONNX vector embeddings run on `ghostshell`!

```bash
git clone https://github.com/piyushs-05/AI-Memory.git
cd AI-Memory
python3 -m venv .venv
.venv/bin/pip install -e .

# Full owner machine:
.venv/bin/mnemo init-client --ssh-host ghostshell --profile owner --scopes personal,work,shared

# Or a work-only machine (never clones personal.git!):
.venv/bin/mnemo init-client --ssh-host ghostshell --profile work --scopes work,shared
```

### 2.3 Add Local 4-Tool MCP Server & Skill

Add to `~/.gemini/config/mcp_config.json` (Antigravity), `~/.cursor/mcp.json`, or Claude/Codex config:

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "/absolute/path/to/AI-Memory/.venv/bin/mnemo",
      "args": ["mcp"]
    }
  }
}
```

Install the `mnemo` skill symlink:

```bash
mkdir -p ~/.gemini/config/skills ~/.agents/skills
ln -sfn /absolute/path/to/AI-Memory/skills/mnemo ~/.gemini/config/skills/mnemo
ln -sfn /absolute/path/to/AI-Memory/skills/mnemo ~/.agents/skills/mnemo
```

---

## 3. Optional Automatic Session Transcript Hook

To export and sync secret-scrubbed session transcripts without asking the agent at all, call `mnemo capture-transcript` from your harness's `SessionEnd` / `Stop` hook (or manually):

```bash
/path/to/AI-Memory/.venv/bin/mnemo capture-transcript /path/to/transcript.jsonl --scope personal --label my-session
```

---

## 4. Backups & Index Rebuild

- **Manual online backup on `ghostshell`:**
  ```bash
  ssh ghostshell '~/Projects/ai-memory/.venv/bin/python ~/.local/share/mnemo/current/scripts/backup_mnemo.py --data-root ~/mnemo --destination ~/.local/share/mnemo/backups'
  ```
- **Re-index vault on `ghostshell`:**
  ```bash
  ssh ghostshell '~/Projects/ai-memory/.venv/bin/mnemo --data-root ~/mnemo index'
  ```
