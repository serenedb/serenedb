---
title: AI coding agents
description: "Set up Claude Code, Cursor and other coding agents with the SereneDB docs over MCP, a server to check SQL on, and the SereneDB agent skills."
sidebar_position: 4
split: headings
---

# AI coding agents

Set up Claude Code, Cursor and other coding agents with the SereneDB docs over MCP, a server to check SQL on, and the SereneDB agent skills. Models know little about SereneDB, and these tools let an agent read the docs and check its SQL before handing it over.

This page sets up agents that write SQL for SereneDB. For agents that query a SereneDB database themselves, see [database for AI agents](https://serenedb.com/use-cases/database-for-ai-agents).

## Docs MCP server

The docs MCP server searches the published SereneDB docs. It runs at `https://api.serenedb.com/mcp` and needs no account or key.

To run the same kind of search, with an MCP tab, over your own documentation, see [Serene Docs Search](./serene-docs-search.mdx).

Add it to Claude Code:

```bash
claude mcp add --transport http serenedb-docs https://api.serenedb.com/mcp
```

Add it to Codex:

```bash
codex mcp add serenedb-docs --url https://api.serenedb.com/mcp
```

Add it to GitHub Copilot in VS Code, in `.mcp.json` at the root of the workspace:

```json
{
  "mcpServers": {
    "serenedb-docs": {
      "type": "http",
      "url": "https://api.serenedb.com/mcp"
    }
  }
}
```

Cursor and other clients that support MCP over Streamable HTTP take the same URL.

| Tool | Arguments | Returns |
| --- | --- | --- |
| `search_docs` | `query`, optional `limit` | Numbered sections with a title, a URL and a snippet |
| `read_section` | `url` from `search_docs` | The page that holds the section, with its subsections and examples |
| `docs_health` | | The state of the search backend and the size of its index |

The published docs can be ahead of the version you run. For the docs of your version, use the MCP endpoint of your own server.

## MCP endpoint of a SereneDB server

A SereneDB server serves the docs of its own version over MCP, and checks SQL against your tables. Add an HTTP endpoint with `?api=mcp` to `--listen`:

```bash
serened ./data --listen 'postgres://127.0.0.1:7890,http://127.0.0.1:8080?api=mcp'
```

Register it with Claude Code:

```bash
claude mcp add --transport http serenedb http://127.0.0.1:8080/mcp \
  --header "Authorization: Basic $(printf 'postgres:' | base64)"
```

Its `check_sql` tool plans a statement with `EXPLAIN` without running it, so the agent sees the error a statement would raise, or whether an index serves it. [MCP endpoint](../reference/http-apis/mcp.md) lists every tool, how a client logs in and the endpoint's limits.

## SereneDB agent skills

The SereneDB agent skills tell an agent which docs page answers a task, what to check before it hands over SQL, and which PostgreSQL habits fail in SereneDB.

Install them in Claude Code:

```text
/plugin marketplace add serenedb/agent-skills
/plugin install serenedb@serenedb
```

The Claude Code plugin also adds the docs MCP server. Codex, Cursor and other agents that read Agent Skills install them with:

```bash
npx skills add serenedb/agent-skills
```

## Docs in serenedb shell

`serenedb shell` holds the same docs as the server and reads them without a network. An agent that runs shell commands can search them:

```bash
serenedb shell -c ".docs <question>"
```

[Browsing the documentation](../reference/cli/serenedb-shell.md#browsing-the-documentation) describes `.docs`, and [sdb_docs](../reference/sql/functions/docs.md) the SQL functions behind it.
