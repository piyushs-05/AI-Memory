# Mnemo v2 (`ai-memory`)

**Mnemo v2** is a self-hosted, local-first, cross-agent memory system built on **untouched Original Markdown files**, **bi-directional Git-over-SSH sync (~350 ms)**, **Hybrid Vector + BM25 RAG (`sqlite-vec` + `FastEmbed` ONNX + SQLite `FTS5`)**, and a **zero-plumbing 4-tool MCP server**.

Share project plans, decisions, personal notes, and session context seamlessly across **Antigravity, Codex, Claude Code, Cursor**, and **Obsidian** across all your machines — without ever forcing an AI agent to base64-encode files or run multi-step database ceremonies.

> **Legacy v1 Archive:** The earlier 21,941-line v1 codebase is preserved at branch/tag `v1-legacy` / `v1.0-legacy`.

---

## Why Mnemo v2

| Dimension | v1 (Agent-Driven File Sync) | Mnemo v2 (Git + Hybrid RAG + 4-Tool MCP) |
| :--- | :--- | :--- |
| **Syncing 11 Markdown files (~200 KB)** | ~13–16 minutes (35k+ LLM tokens) | **~330–400 ms (0 file tokens in LLM)** |
| **MCP tool surface** | 29 tools + strict session ceremony | **4 tools** (`mnemo_sync`, `mnemo_search`, `mnemo_read`, `mnemo_remember`) |
| **Canonical storage** | Rigid JSON-Schema frontmatter + duplicate caches | **Plain Original Markdown** (frontmatter optional; any `.md`/`.txt`/`.pdf` works) |
| **Retrieval quality** | Keyword-only (`FTS5` BM25) | **Hybrid Vector (`BAAI/bge-small-en-v1.5` + `sqlite-vec`) + `FTS5` BM25 + RRF** |
| **Multi-machine sync** | Push-only | **Bi-directional `git pull --rebase` + `git push` + automatic conflict preservation** |
| **Codebase footprint** | ~21,900 lines | **~2,500 lines** of clean, modular Python |

---

## System Architecture

```mermaid
flowchart LR
    subgraph Client["Client Workstation (Linux / macOS / Windows)"]
        AGENT["AI Agent<br/>(Antigravity, Codex, Claude, Cursor)"]
        MCP["Local `mnemo mcp` (4 Tools)<br/>Reads disk & runs native Git directly"]
        LOCAL["~/Documents/Mnemo/{personal,work,shared}/<br/>Plain Markdown + Obsidian-ready folders"]
    end

    subgraph Host["Memory Host (`ghostshell` · Loopback 127.0.0.1:8765)"]
        BARE["Bare Git Repos over SSH<br/>~/mnemo/repos/{personal,work,shared}.git"]
        HOOK["POSIX `post-receive` Hook<br/>Instant checkout + loopback index trigger"]
        VAULT["Live Server Vault<br/>~/mnemo/vault/{personal,work,shared}/"]
        IDX["Incremental Indexer<br/>Heading Breadcrumb Chunker + SHA-256 Cache<br/>FastEmbed (`BAAI/bge-small-en-v1.5` ONNX)"]
        DB[("Single SQLite File (`mnemo.sqlite3`)<br/>`sqlite-vec` SIMD Cosine + `FTS5` BM25 + RRF")]
        HTTP["Loopback HTTP API (`server.py`)<br/>/health · /v1/search · /v1/read · /v1/index"]
    end

    AGENT -- "1. mnemo_sync / mnemo_remember<br/>(~15 tokens, 1 call)" --> MCP
    MCP <--> LOCAL
    MCP == "2. git pull --rebase + git push<br/>(~350 ms over SSH, 0 LLM file tokens)" ==> BARE
    BARE --> HOOK --> VAULT --> IDX --> DB
    AGENT -- "3. mnemo_search / mnemo_read" --> MCP
    MCP == "4. SSH host-rpc -> 127.0.0.1:8765" ==> HTTP --> DB
    HTTP --> VAULT
```

### Core Subsystems

1. **Control Plane vs. Data Plane Separation (`mcp_server.py`, `git_sync.py`):**
   `mnemo mcp` runs **locally** on each client machine. When an agent calls `mnemo_sync(source_path="/path/to/project/plan", domain="ops-control-plane")`, local Python copies indexable files into `~/Documents/Mnemo/<scope>/<domain>/` (automatically skipping `.git`, `node_modules`, `.venv`, symlinks, and `.env`/`*.key` secrets) and runs native `git pull --rebase` + `git push` over multiplexed SSH (`ControlMaster`) in ~350 ms.
2. **Zero-Data-Loss Bi-Directional Git Sync (`git_sync.py`, `server.py`):**
   Each scope (`personal`, `work`, `shared`) is its own bare Git repository on the host (`repos/<scope>.git`), giving hard scope isolation at the Git/SSH layer, full commit history, and automatic line-level merges. If two machines edit the exact same line concurrently, Mnemo preserves the local file alongside `origin/main` as `<stem>.conflict-<host>-<timestamp>.md` so zero text is ever lost.
3. **Structure-Aware Chunking & SHA-256 Embedding Cache (`chunker.py`, `indexer.py`):**
   Markdown files require **zero YAML frontmatter** (optional `title`/`tags` frontmatter is parsed non-fatally if present). Files are split along `#`–`####` heading hierarchies with exact 1-based line numbers (`start_line`–`end_line`) and prepended heading breadcrumbs (`[personal/ops-control-plane/00-overview.md > Architecture > Milestone 2]`). Every chunk is hashed (`embed_sha256`) into `embedding_cache` so editing 1 paragraph in a 20-section document only embeds that 1 changed chunk.
4. **Hybrid RRF Search (`store.py`, `embedder.py`):**
   Combines SIMD-accelerated cosine similarity (`sqlite-vec` `vec_distance_cosine` over 384-dim `BAAI/bge-small-en-v1.5` ONNX vectors) with SQLite `FTS5` BM25 keyword ranking via **Reciprocal Rank Fusion (RRF)** and gentle exponential freshness decay — strictly filtered by the caller's authorized token scopes in SQL before ranking.
5. **Secret Scrubbing & Session Transcript Export (`hooks.py`):**
   Automatically redacts API keys (`sk-*`, `AIza*`, `AQ.*`, `ghp_*`), Mnemo/AI-Memory bearer tokens (`mnm_*`, `aim_*`), PEM private keys, and `password:` strings from `mnemo_remember` notes and exported agent JSONL transcripts (`mnemo capture-transcript`).

---

## The 4 MCP Tools

| Tool | Arguments | What It Does |
| :--- | :--- | :--- |
| **`mnemo_sync`** | `source_path?`, `domain?`, `scope?` | Bi-directionally pulls & pushes `~/Documents/Mnemo/`. When `source_path` is given, imports external project docs/notes into `<scope>/<domain>` and pushes + indexes in one ~350 ms call. |
| **`mnemo_search`** | `query`, `scope?`, `domain?`, `top_k=6` | Runs Hybrid Semantic Vector + `FTS5` BM25 RRF search and returns ranked snippets with `path`, `heading_path`, and `L<start>-L<end>`. |
| **`mnemo_read`** | `path`, `heading?`, `start_line?`, `end_line?`, `max_chars=12000` | Reads the untouched original Markdown file or isolates a specific `# Heading` subtree (reads locally in <1 ms when cloned, or from host). |
| **`mnemo_remember`** | `note`, `domain="general"`, `scope?`, `kind="note"`, `title?` | Appends a timestamped, secret-scrubbed Markdown entry to `~/Documents/Mnemo/<scope>/<domain>/memory.md` and Git-syncs + indexes immediately. |

---

## Repository Layout

```text
AI-Memory/
├── src/mnemo/
│   ├── config.py          # ServerConfig & ClientConfig (~/.config/mnemo/client.json)
│   ├── auth.py            # SHA-256 hashed Bearer tokens & scope permissions
│   ├── chunker.py         # Non-fatal frontmatter, heading-breadcrumb chunker, PDF text & section reader
│   ├── embedder.py        # FastEmbedder (BAAI/bge-small-en-v1.5 ONNX) + DeterministicHashEmbedder
│   ├── store.py           # SQLite WAL + sqlite-vec SIMD cosine + FTS5 BM25 + RRF fusion
│   ├── indexer.py         # Stat/SHA-256 differential scanner & incremental chunk embedder
│   ├── server.py          # Bare Git repo + post-receive hook initializer & loopback HTTP API
│   ├── git_sync.py        # Client Git-over-SSH pull/commit/push, external importer & conflict saver
│   ├── hooks.py           # Secret scrubber, memory.md writer & JSONL session transcript exporter
│   ├── mcp_server.py      # Local 4-tool stdio MCP server
│   ├── migrate_v1.py      # Lossless v1 vault & token-hash migrator
│   └── cli.py             # Unified `mnemo` / `ai-memory` CLI
├── skills/mnemo/          # Portable `mnemo` skill (SKILL.md, references/, templates/)
├── scripts/
│   ├── deploy_ghostshell.py  # One-command SSH host deployment, v1 migration & systemd activation
│   └── backup_mnemo.py       # Online SQLite backup + Git/vault snapshot
└── tests/                 # Unit & end-to-end tests (chunking, Hybrid RAG, Git sync, MCP, migration)
```

---

## Quick Start

### 1. Local Install & Test

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest -q
```

### 2. Deploy Server to Your Memory Host (`ghostshell`)

```bash
.venv/bin/python scripts/deploy_ghostshell.py --ssh-host ghostshell
```

### 3. Initialize Client Clones & Connect Antigravity / Codex / Cursor

```bash
# Clone ~/Documents/Mnemo/{personal,work,shared} and save ~/.config/mnemo/client.json
.venv/bin/mnemo init-client --ssh-host ghostshell --profile owner --scopes personal,work,shared

# Install the Mnemo skill globally via symlinks
mkdir -p ~/.gemini/config/skills ~/.agents/skills
ln -sfn "$(pwd)/skills/mnemo" ~/.gemini/config/skills/mnemo
ln -sfn "$(pwd)/skills/mnemo" ~/.agents/skills/mnemo
```

Add the **local** `mnemo mcp` server to `~/.gemini/config/mcp_config.json` (no tokens in config):

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "/home/mrelectron/Projects/AI-Memory/.venv/bin/mnemo",
      "args": ["mcp"]
    }
  }
}
```

### 4. Everyday Prompts

- **Sync a project's docs or local notes in 1 call (~350 ms):**
  > Use `mnemo_sync` to sync `./plan` under domain `ops-control-plane` in my `personal` scope.
- **Save key decisions from a chat:**
  > Use `mnemo_remember` to save our architecture decisions from this chat under domain `ops-control-plane`.
- **Recall across any machine or agent:**
  > Search Mnemo for my `ops-control-plane` architecture and Milestone 2 plan, and read the relevant sections.

See [DEPLOYMENT-GUIDE.md](./DEPLOYMENT-GUIDE.md) for multi-machine setup, scoped work-only profiles, automatic transcript hooks, and backups.
