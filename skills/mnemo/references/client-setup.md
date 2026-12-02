# Client Setup & MCP Configuration

## 1. Initialize Local Client Clones

```bash
mnemo init-client --ssh-host ghostshell --profile owner --scopes personal,work,shared
```

This writes `~/.config/mnemo/client.json` and clones `~/Documents/Mnemo/{personal,work,shared}/`.

## 2. Configure Local 4-Tool MCP Server

Point your AI harness (`~/.gemini/config/mcp_config.json`, Cursor, Claude Desktop, Codex) to the **local** `mnemo mcp` command so `mnemo_sync` has direct access to your local disk:

```json
{
  "mcpServers": {
    "ai-memory": {
      "command": "/path/to/AI-Memory/.venv/bin/mnemo",
      "args": ["mcp"]
    }
  }
}
```

## 3. Install the `mnemo` Skill

```bash
mkdir -p ~/.gemini/config/skills ~/.agents/skills
ln -sfn /path/to/AI-Memory/skills/mnemo ~/.gemini/config/skills/mnemo
ln -sfn /path/to/AI-Memory/skills/mnemo ~/.agents/skills/mnemo
```
