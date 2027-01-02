---
title: MCP endpoint
description: "Serve the SereneDB docs and a SQL check to AI agents over MCP: start the endpoint, log in from a client and use its six tools."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

An HTTP listener with `?api=mcp` serves AI agents over the [Model Context Protocol](https://modelcontextprotocol.io) (MCP). Its tools search and read the docs of the server's own version, and check SQL against your tables without running it. An agent that uses them sees the server's error for a statement before it hands the statement over.

To give an agent its own login role and scope what it can read and change, see [database for AI agents](https://serenedb.com/use-cases/database-for-ai-agents).

## Start the endpoint

Add an HTTP listener with `?api=mcp` to the [`--listen`](../cli/serened.mdx) flag of the server. The flag takes every listener in one comma-separated value, and a second `--listen` replaces the first, so keep the PostgreSQL listener in the same value:

```bash
serened ./data --listen 'postgres://127.0.0.1:7890,http://127.0.0.1:8080?api=mcp'
```

The endpoint is `POST /mcp` on that listener, here `http://127.0.0.1:8080/mcp`.

The tools resolve tables in the `postgres` database. `db=` names another database, as in `?api=mcp&db=shop`, and the server does not start when that database does not exist.

One listener can serve MCP and the [OpenTelemetry API](../../observability/opentelemetry.md) together, as `?api=mcp&api=otel`. The [Elasticsearch API](../../integrations/elasticsearch-api.md#enabling-the-api) takes a listener of its own.

Check that the endpoint answers:

```bash
curl -s -u postgres: http://127.0.0.1:8080/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

## Log in

Every request logs in as a role, and the [client authentication rules](../../operate/security/client-authentication.md#logins-to-the-http-apis) decide as they do for a `psql` login. The `Authorization` header carries the base64 encoding of `role:password` after `Basic`, `Bearer` or `ApiKey`. A request without the header gets `401 Unauthorized`, also from the local machine.

With the default rules, only `postgres` logs in without a password, and only from the local machine. Any other role logs in with its password.

The tools run as that role. `check_sql` sees only the tables the role may use, and reports a privilege the role lacks as an error, so give the agent a role of its own with the [privileges](../../operate/security/privileges.md) its queries need.

A listener started with `anonymous_role=<role>`, as `?api=mcp&anonymous_role=agent`, logs a request without the header in as that role. The role needs `LOGIN`, and a rule of the client authentication rules must admit it, usually with `trust`.

Anyone can decode base64, so anyone who reads the traffic reads the password in the header. Serve the endpoint on `https://` when other hosts reach it: the [`serened` flags](../cli/serened.mdx) `--tls_cert` and `--tls_key` set its certificate.

## Add it to an MCP client

Register the endpoint with Claude Code, with the header of `postgres`, which has no password:

```bash
claude mcp add --transport http serenedb http://127.0.0.1:8080/mcp \
  --header "Authorization: Basic $(printf 'postgres:' | base64)"
```

For a role with a password, encode both, as in `$(printf 'agent:its-password' | base64)`. Other clients that connect to MCP servers over Streamable HTTP take the same URL and header.

[AI coding agents](../../integrations/coding-agents.md) sets up the public docs server and the SereneDB agent skills next to this endpoint.

## Tools

| Tool | Arguments | Returns |
| --- | --- | --- |
| `search_docs` | `query`, optional `limit` | The best matching sections of the docs, each with a title, a path and a snippet |
| `read_doc` | `path` | A page or a section as Markdown |
| `list_docs` | optional `prefix` | Pages, or the sections of a page, as `path - title` lines |
| `list_objects` | optional `kind` | The objects the docs describe, one line each |
| `describe_object` | `name`, optional `kind` | The docs of an object, found by its name or an alias |
| `check_sql` | `sql` | The plan of a statement, or the error the server raises for it |

The doc tools read the docs built into the server, the same docs the [documentation functions](../sql/functions/docs.md) query. A tool answers with one text, and marks the text as an error when the tool fails.

### `search_docs`

`query` takes keywords, a question or pasted text such as an error message. It also takes the search syntax of [`sdb_docs.search`](../sql/functions/docs.md#sdb_docssearchquery-max_hits), such as `"inverted index"` for a phrase or `tokeniz*` for a prefix, and a term can name the field it must be in, as `title:job`. An exclusion, `-term` or `NOT`, fails the search.

`limit` sets how many hits come back, 5 by default and at most 10: a larger value returns 10. Each hit is numbered and has a title, a path for `read_doc` and a snippet of its text. A search that matches nothing returns `No results.`

### `read_doc`

`path` takes a path that `search_docs` or `list_docs` returned, or a link found in a page. A page path such as `reference/sql/statements/create-job.md` works too, and so does a `serenedb.com/docs` URL. The path a page had before it moved opens the page at its current path.

The reply starts with a `path:` line and, for a section, an `in:` line with the headings above it. The page or section follows as Markdown, with its links rewritten as paths that `read_doc` takes.

A page longer than about 40,000 characters is cut, and the reply lists the page's sections to read one at a time. A path that matches no page fails, and the error names the path.

### `list_docs`

Without `prefix`, `list_docs` lists every page. A folder such as `analytics/` lists the pages in it, and the path of a page lists the page's sections. Each line is `path - title`, and the line of a section ends with the headings above it in parentheses. A prefix that matches nothing returns `No documentation under prefix:` and the prefix.

### `list_objects`

Each line holds an object's signature, its kind in parentheses and a summary. `kind` keeps the objects of one kind of [the object catalog](../sql/functions/docs.md#the-object-catalog), such as `function`, `type` or `setting`, and leaves the kind out of the lines. An unknown kind fails, and the error lists the known kinds.

### `describe_object`

`name` takes the name of an object or one of its aliases, in any case: `INT8` finds `BIGINT`. When several objects carry the name, such as a function and a data type, the reply describes each of them, and `kind` keeps one kind.

For each object, the reply gives its signature, kind and path, then its section of the docs, or the summary of its row when a reference table describes it. A section longer than 4,000 characters is cut, with a note to read the rest with `read_doc`.

When the docs miss the name, the reply says `No documented object named:` and the name, and lists objects with similar names and the pages that mention the name. A function or setting of that name that the server has comes from the server's own catalog, as `pg_size_pretty(bytes) (macro)`, and the reply is not marked as an error then.

### `check_sql`

`check_sql` plans one statement with `EXPLAIN` and never runs it, so a `DELETE` it checks deletes nothing. A statement that plans returns `Valid. The plan:` and the plan. For a statement that `EXPLAIN` does not take, such as `GRANT` or `COMMENT ON`, it checks only the syntax and returns `Valid syntax.` A statement the server rejects returns `Invalid:` and the server's error with its hint:

```bash
curl -s -u postgres: http://127.0.0.1:8080/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"check_sql","arguments":{"sql":"SELEC 1"}}}'
```

```json
{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"Invalid: syntax error at or near \"1\"\n\nLINE 1: SELEC 1\n              ^\nHINT: Did you mean \"SELECT\"?"}],"isError":false}}
```

Tables resolve in the listener's database, with the privileges of the role that logged in. The plan shows whether an inverted index serves a predicate: the index serves it when the `IRESEARCH_SCAN` of the table lists it under `Index Filter`. [Query plans](../../analytics/performance/query-plans.md) explains how to read a plan.

More than one statement fails, and so does a statement that starts with `EXPLAIN`.

## Protocol

The endpoint takes JSON-RPC 2.0 requests and answers each request with one JSON body. It keeps no session from one request to the next.

| Method | Result |
| --- | --- |
| `initialize` | The protocol version, the server's name and version, and instructions for the agent |
| `ping` | An empty object |
| `tools/list` | The six tools with the JSON schemas of their arguments |
| `tools/call` | The tool's text, with `isError` set to `true` when the tool failed |

`initialize` takes the protocol versions `2025-06-18`, `2025-03-26` and `2024-11-05`, and answers any other version with `2025-06-18`. A notification, which is a request without an `id`, gets `202 Accepted` and no body.

| Request | Answer |
| --- | --- |
| A body that is not JSON | `400 Bad Request` with the JSON-RPC error `-32700` |
| A batch of requests in a JSON array, or another JSON value that is not an object | `400 Bad Request` with the error `-32600` |
| An unknown method | The error `-32601` |
| An unknown tool, or an argument of the wrong type | The error `-32602` |
| A `GET`, which some clients send to open an event stream | `405 Method Not Allowed` with `Allow: POST`, as for `PUT`, `DELETE` and `HEAD` |
| A request without credentials, or with a login the rules refuse | `401 Unauthorized` |

## Limits

- A request body holds at most 4 MiB, the limit of the HTTP transport of the MCP TypeScript SDK, and a larger one gets `413 Content Too Large`. A listener that also serves the OpenTelemetry API takes bodies up to that API's limit of 100 MiB.
- `search_docs` returns at most 10 hits.
- `read_doc` cuts a page after about 40,000 characters, and `describe_object` cuts each section after 4,000.
- `check_sql` checks one statement at a time.

[HTTP compression](./index.md) covers compressed request bodies and responses, which this endpoint takes and sends as the others do.
