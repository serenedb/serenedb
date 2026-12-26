---
title: Configure the server
description: "Configure SereneDB at startup and while it runs, give roles and databases defaults, and see what a restart keeps."
sidebar_position: 3
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB takes its configuration at startup, from the flags of `serened` and a few environment variables, and while it runs, from the settings that SQL changes. Defaults stored for roles and databases give sessions their starting values.

## Command line flags

`serened` takes the server directory and flags:

```sh
serened /var/lib/serenedb --listen 'postgres://0.0.0.0:7890' --cpu_threads=16
```

`serened --help` lists the flags, and the [command line reference](../reference/cli/serened.mdx) describes each one. A flag takes effect when the server starts, so a change to it takes a restart. The [`sdb_flags`](./monitoring.md#server-flags) table shows the value of each flag the server runs with.

Some flags give a setting its starting value: `--cpu_threads` sets `threads`, `--temp_directory` sets `temp_directory` and `--log_level` sets `logging_level`. A superuser can change such a setting while the server runs, as the next sections describe. `temp_directory` changes only until a query first uses it: after that, `SET GLOBAL temp_directory` fails with `Cannot switch temporary directory after the current one has been used`.

### Flag files

`--flagfile=<file>` reads flags from a file, with one `--flag=value` on each line and `#` at the start of a comment line. The `.deb` package starts the server with `--flagfile=/etc/serenedb/serened.conf`, as [Install on Debian / Ubuntu](../get-started/install/debian-ubuntu.md#connect-from-another-machine) shows. A flag on the command line after `--flagfile` overrides the file:

```sh
serened --flagfile=/etc/serenedb/serened.conf --cpu_threads=8
```

## Environment variables

| Variable | Effect |
|---|---|
| `FLAGS_<name>` | The value of the flag `--<name>`, when `--fromenv=<name>` or `--tryfromenv=<name>` asks for it. A variable that `--fromenv` names stops the server at startup when it is not set, and `--tryfromenv` skips it. |
| `POSTGRES_PASSWORD` | The password of the `postgres` role, set when the server creates its server directory. Later starts ignore it. |
| `AWS_ACCESS_KEY_ID`, `AWS_REGION` and other AWS variables | The server's own credentials and region for `s3://` paths, as [The server's own credentials](../data/object-storage/credentials.md#the-servers-own-credentials) describes. |
| `HTTP_PROXY` | The proxy of the server's HTTP requests: the starting value of the `http_proxy` and `azure_http_proxy` settings. A secret of `TYPE http` with `PROVIDER env` takes it too, as [Secret providers](../data/object-storage/credentials.md#secret-providers) describes. |

`TZ` does not set the time zone of sessions: `TimeZone` starts as `Etc/UTC`, and a [default for a role or a database](#defaults-for-roles-and-databases) changes it. [Run with Docker](../get-started/install/docker.md) lists the variables of the container image.

## Settings

Settings change how the server works while it runs. `SET SESSION` changes a setting for the session, `SET LOCAL` for the current transaction and `SET GLOBAL` for the whole server. A plain `SET` uses the setting's own scope, which [All settings](../reference/settings.md#configuration-reference) lists for each setting. `RESET` returns a setting to its default.

[Change a setting](../reference/settings.md#change-a-setting) describes the scopes and who may change which setting. `SHOW`, `current_setting()` and the `pg_settings` view read the values, as [Read a setting](../reference/settings.md#read-a-setting) shows.

## Defaults for roles and databases

`ALTER DATABASE` and `ALTER ROLE` store values that sessions start with:

- `ALTER ROLE ALL SET` for every session.
- `ALTER DATABASE name SET` for every session in the database.
- `ALTER ROLE name SET` for every session of the role.
- `ALTER ROLE name IN DATABASE db SET` for the sessions of the role in that database.

At login a session applies them in this order, and each value overrides the one before. The settings the client sends when it connects, such as [`options`](../get-started/connect.md#connection-strings), come after them. `RESET` of such a setting returns it to the value the session started with.

A run of a [job](../reference/sql/statements/create-job.md#security) and the workers of a [subscription](../reference/sql/statements/create-subscription.md) start with the values stored for their owner in the same way.

Here a database `shop` and a role `reporting` get defaults:

<SqlLogicTest id="operate/configure/role_defaults" />

A session of `reporting` in `shop` starts with all three values:

<SqlLogicTest id="operate/configure/role_session" />

`pg_db_role_setting` lists the stored values, and [ALTER ROLE](../reference/sql/statements/alter-role.md#notes) tells who may store them. A setting that exists only for the whole server, such as `temp_directory`, is skipped at login with a warning.

## When a change takes effect

| Change | Takes effect |
|---|---|
| A flag | When the server starts |
| A change for the session or the transaction | At once, in that session or transaction |
| A change for the whole server, such as `SET GLOBAL` | At once, in every session that has not set its own value, open sessions included |
| `SET hba`, `SET sdb_ident` | At once, for the logins that follow |
| `ALTER ROLE ... SET`, `ALTER DATABASE ... SET` | At the next login or run of a job, while open sessions keep their values |

A read-only setting, such as `server_version`, cannot be changed: `SET` fails with `parameter "server_version" cannot be changed`.

## What a restart keeps

A restart keeps:

- The defaults that `ALTER ROLE ... SET` and `ALTER DATABASE ... SET` store.
- The rules that `SET hba` and `SET sdb_ident` set, which the server keeps in `pg_hba.conf` and `pg_ident.conf` in the server directory. [Client authentication](./security/client-authentication.md#the-hba-ruleset) describes them.
- Persistent secrets.

A restart drops the values that `SET GLOBAL` set: each setting returns to its default, or to the value its flag gives it. It also ends all sessions, with the values that they set and their temporary secrets.

Here a superuser sets a value for the whole server:

<SqlLogicTest id="operate/configure/set_global" />

After a restart, the value is gone:

<SqlLogicTest id="operate/configure/after_restart" />

The defaults of `reporting` and `shop` from [Defaults for roles and databases](#defaults-for-roles-and-databases) still apply:

<SqlLogicTest id="operate/configure/role_session_after_restart" />

There is no `ALTER SYSTEM`, and the server reads no `postgresql.conf`. To give a setting the same server-wide value at every start, pass its flag where one exists, or run `SET GLOBAL` again after each start. For a setting that a session can take, a default for a role or a database lasts across restarts.
