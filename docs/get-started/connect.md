---
title: "Connect to SereneDB: psql, drivers, TLS"
sidebar_label: Connect
description: "Connect to SereneDB with psql or a PostgreSQL driver, write a connection string, and set up TLS and connection pools."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB speaks the PostgreSQL wire protocol, so `psql` and PostgreSQL drivers connect to it with the same settings they take for a PostgreSQL server.

[PostgreSQL compatibility](../reference/postgresql-compatibility/index.md) covers what else SereneDB shares with PostgreSQL: the SQL dialect and the system catalogs. Once you are connected, the [SQL tutorial](../reference/sql/index.md) walks through creating, querying and joining tables.

## Default port, user and database

A server started without flags listens on `127.0.0.1`, port `7890`, so only clients on the same machine reach it. The [`--listen`](../reference/cli/serened.mdx) flag sets the addresses and ports, as [Connect from another machine](./install/debian-ubuntu.md#connect-from-another-machine) shows.

A fresh server has one database and one role that can log in, both named `postgres`. The role is a superuser, and it has no password unless the server was first started with `POSTGRES_PASSWORD`. Without a password, `postgres` logs in only from the same machine. [The first connection](../operate/security/index.md#the-first-connection) shows how to set one for logins from other machines.

A client that names no database connects to the database named after its user.

## Connect with psql

```sh
psql -h 127.0.0.1 -p 7890 -U postgres -d postgres
```

PostgreSQL clients connect to port `5432` unless they are told otherwise, so give the port. Without `-h`, `psql` connects over a unix socket, which a server started without flags does not create.

For connections over a unix socket, add a `postgres://` endpoint with a directory and a `port` to `--listen`. The server then creates the socket `.s.PGSQL.<port>` in that directory, where `psql -h <directory>` finds it:

```sh
serened ./data --listen 'postgres://127.0.0.1:7890,postgres:///tmp?port=7890'
psql -h /tmp -p 7890 -U postgres
```

On Linux a name that starts with `@` instead of a directory makes an abstract socket, which leaves no file behind: `postgres:///@sdb?port=7890` is what `psql -h @sdb -p 7890` connects to.

The `serenedb` binary has a client of its own, [`serenedb psql`](../reference/cli/serenedb-psql.md), which takes the same connection flags as `psql`.

PostgreSQL drivers connect the same way from [C++](../integrations/drivers/cpp.md), [C#](../integrations/drivers/csharp.md), [Go](../integrations/drivers/go.md), [Java](../integrations/drivers/java.md), [JavaScript](../integrations/drivers/javascript.md), [PHP](../integrations/drivers/php.md), [Python](../integrations/drivers/python.md), [R](../integrations/drivers/r.md), [Ruby](../integrations/drivers/ruby.md) and [Rust](../integrations/drivers/rust.md), and SQL clients such as [DataGrip](../integrations/sql-clients/datagrip.md) and [DBeaver](../integrations/sql-clients/dbeaver.md) add SereneDB as a PostgreSQL data source.

## Connection strings

Drivers and tools take the connection settings as one string, in URI form or in keyword form. These two strings reach the same server and database:

```text
postgresql://postgres@127.0.0.1:7890/postgres
host=127.0.0.1 port=7890 user=postgres dbname=postgres
```

A URI may also start with `postgres://`. A password follows the user name after a colon, as in `postgresql://app:secret@db.example.com:7890/shop`. Other settings follow a `?` in a URI and are more `name=value` pairs in the keyword form. `psql` takes a connection string in place of its flags:

```sh
psql "postgresql://app@db.example.com:7890/shop?sslmode=require&application_name=reports"
psql "host=db.example.com port=7890 user=app dbname=shop sslmode=require application_name=reports"
```

- `application_name` names the client in `pg_stat_activity`.
- `options` sets settings for the session, as in `options='-c TimeZone=Europe/Berlin'`.
- `sslmode` decides whether the connection uses TLS: see [Client](#client).

[Connection parameters](../integrations/index.md#connection-parameters) describes how the server applies them. Clients built on libpq, `psql` among them, read a setting the string leaves out from an environment variable such as `PGHOST`, `PGPORT` or `PGUSER`.

## Drivers

Any PostgreSQL driver connects with the settings above. [Integrations](../integrations/index.md#drivers) lists the drivers SereneDB is tested with, and the guide of each one shows how to install it, connect and run queries.

## TLS

### Server

A `postgres://` endpoint encrypts connections with TLS when the server has a certificate and its private key, in PEM files. `--tls_cert` and `--tls_key` give them to every endpoint, and `cert=` and `key=` on an endpoint give them to that endpoint alone. `sslmode=` on the endpoint sets which connections it accepts:

| `sslmode` | Accepted connections |
|---|---|
| `disable` | Connections without TLS. |
| `allow`, `prefer` (the default) | Connections with TLS when the client asks for it, and connections without TLS. Without a certificate, the endpoint offers no TLS. |
| `require` | Connections with TLS only. A connection without TLS fails with `SSL connection is required`. |
| `verify-ca`, `verify-full` | Connections with TLS and a client certificate that the CA of `--tls_ca` or `ca=` signed. A client without such a certificate fails in the TLS handshake. |

This server accepts only connections with TLS, on all of its addresses:

```sh
serened ./data --listen 'postgres://0.0.0.0:7890?sslmode=require' --tls_cert=/etc/serenedb/server.crt --tls_key=/etc/serenedb/server.key
```

The server does not start when an endpoint with `require` or a `verify-` mode has no certificate, or when an endpoint with a `verify-` mode has no CA. A unix socket endpoint takes no `sslmode`. `--tls_min_version`, `--tls_ciphers` and `--tls_groups` choose the TLS protocol versions and algorithms the server allows. The [command line reference](../reference/cli/serened.mdx) gives their defaults.

A client either asks the endpoint for TLS before the handshake, as every PostgreSQL client can, or starts the TLS handshake as soon as it connects, which saves a round trip. A client that starts the handshake at once has to offer the `postgresql` application protocol (ALPN) in it, or the endpoint closes the connection after the handshake. A client that offers application protocols but not `postgresql` fails the handshake with the `no_application_protocol` alert, whichever way it starts TLS. An `https://` endpoint offers `http/1.1` the same way, and refuses a client that offers only other protocols, such as `h2`, with the same alert.

`SELECT pg_reload_conf()` reads the certificate, key and CA files of every endpoint again, so a certificate renewed in place takes effect without a restart: connections that start after it use the files as they are then, and open connections keep the certificate they started with. When a file does not load, the endpoint keeps its certificate and `pg_reload_conf()` raises a warning that names the file and the error.

The `verify-` modes check who signed a client certificate. To log a client in by the name in its certificate, use a `hostssl` rule with the `cert` method or with `clientcert=verify-full`, as [Client authentication](../operate/security/client-authentication.md) describes.

### Client

The client sets its own `sslmode` in the connection string:

- `prefer`, the default of libpq, uses TLS when the server offers it.
- `require` uses TLS, and fails when the server does not offer it.
- `verify-full` also checks the server's certificate: a CA the client trusts has to have signed it, and it has to name the host the client connects to. `sslrootcert` names the file of that CA's certificate.

For a client certificate, `sslcert` and `sslkey` name its files:

```sh
psql "host=db.example.com port=7890 user=alice dbname=shop sslmode=verify-full sslrootcert=ca.crt sslcert=alice.crt sslkey=alice.key"
```

`sslnegotiation=direct`, in libpq 17 and later, starts the TLS handshake as soon as the client connects and offers the `postgresql` protocol in it. It needs `sslmode=require` or a `verify-` mode:

```sh
psql "host=db.example.com port=7890 user=alice dbname=shop sslmode=require sslnegotiation=direct"
```

`pg_stat_ssl` shows whether the current session uses TLS:

<SqlLogicTest id="get-started/connect/ssl" hideResult />

With TLS, `ssl` is `t`, and `version` and `cipher` name the protocol version and the cipher, such as `TLSv1.3` and `TLS_AES_256_GCM_SHA384`.

## Connection pools

A connection pool keeps connections to the server open and hands them to its clients in turn. What a pool needs from the server:

- **Connections:** the server accepts any number of connections by default. `--max_connections`, or `max_connections=` on one endpoint, caps them, and a connection over the cap fails with `too many connections` (SQLSTATE `53300`). Keep the pool's size under the cap.
- **Idle connections:** the server does not close a connection for being idle.
- **A reset:** [`DISCARD ALL`](../reference/sql/statements/discard.md) returns a session to the state it started in. It drops the session's prepared statements, temporary tables and temporary secrets, and resets the settings the session changed. A pool runs it before it hands a connection to the next client. It cannot run inside a transaction block.
- **Cancellation:** the server cancels a running statement on a cancel request, which `psql` sends on Ctrl+C. The statement fails with `canceling statement due to user request`. A pool between the client and the server has to pass such requests on.

A pool that gives a client a connection for one transaction at a time shares the session among its clients. Settings changed with `SET`, prepared statements, temporary tables and temporary secrets then stay with the connection for the next client. `SET LOCAL` changes a setting only until the transaction ends.

[Best practices for using connections](../analytics/performance/index.md#best-practices-for-using-connections) tells when more connections help.

## HTTP APIs

The server also answers HTTP, on the `http://` and `https://` endpoints of `--listen`: the [Elasticsearch API](../integrations/elasticsearch-api.md#enabling-the-api), the [MCP endpoint](../reference/http-apis/mcp.md) and [OpenTelemetry](../observability/opentelemetry.md#receiving-otlp-over-http) exports. The same [client authentication](../operate/security/client-authentication.md#logins-to-the-http-apis) rules check their logins, and [HTTP compression](../reference/http-apis/index.md) works on all of them.
