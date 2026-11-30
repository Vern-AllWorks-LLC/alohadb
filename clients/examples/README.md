# AlohaDB client examples

| File | What it shows |
|---|---|
| `claude_memory_agent.py` | A terminal chat agent on Claude (`anthropic` Python SDK, model `claude-opus-5-5`) that recalls the user's memories before each answer and queues the conversation for memory extraction afterwards |
| `mcp.json` | MCP server configuration for Claude Code (project `.mcp.json`) and Claude Desktop (`claude_desktop_config.json`) |
| `otel_tracing.py` | Point an OpenTelemetry-instrumented agent at the AlohaDB OTLP receiver |

## Memory agent

```
pip install alohadb anthropic
export ANTHROPIC_API_KEY=...
export ALOHADB_URL=http://db-host:8432 ALOHADB_API_KEY=ak_...
python claude_memory_agent.py --user u42
```

## MCP server in Claude Code / Claude Desktop

Install the server with the `mcp` extra (Python 3.10+): `pip install 'alohadb[mcp]'` (or `pipx install 'alohadb[mcp]'`), which puts `alohadb-mcp` on the PATH.

- **Claude Code:** copy `mcp.json` to `.mcp.json` in the project root (shared with the team), or add it for yourself with
  `claude mcp add alohadb -e ALOHADB_URL=http://db-host:8432 -e ALOHADB_API_KEY=ak_... -e ALOHADB_USER_ID=u42 -- alohadb-mcp`.
- **Claude Desktop:** merge the `mcpServers` entry into `claude_desktop_config.json` (Settings, Developer, Edit Config) and restart the app. Use the full path to `alohadb-mcp` if it is not on the app's PATH.

`ALOHADB_GRAPH` is optional; it is the default graph for the `graph_query` tool (for agent memory, the graph registered with `agentmem_register_graph('memory')`).

For a shared server over HTTP instead of stdio: `alohadb-mcp --transport streamable-http --host 0.0.0.0 --port 8765` (endpoint `http://host:8765/mcp`). The server has no authentication of its own, and every client acts with its API key and default user, so keep it on a private network. In this mode `add_document` does not read local files (set `ALOHADB_MCP_ALLOW_FILES=1` to allow it).
