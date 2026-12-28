---
redirect_from:
    - /docs/security
title: "Security: roles, privileges and authentication"
sidebar_label: Security
description: "SereneDB access control at a glance: roles, privileges and client authentication. Connect first as postgres and set a password for remote access."
sidebar_position: 12
split: page
---

SereneDB manages access with the same model as PostgreSQL: **roles** own database objects and hold **privileges**, and every client connection is authenticated against a **host-based authentication** ruleset before it may act as a role.

There is no separate concept of a "user" or a "group" — a role can log in like a user, be granted to other roles like a group, or both. Roles are global to the server, not per-database.

The model in one picture:

1. [Client authentication](./client-authentication.md) decides whether a connection may act as the role it claims to be — by password, or by an explicit trust rule.
2. [Roles](./roles.md) are the identities: their attributes control what a role may do at the server level (log in, create databases, create other roles).
3. [Privileges](./privileges.md) control what a role may do to individual objects (read a table, use a sequence, execute a function). The owner of an object holds every privilege on it and hands out the rest with [`GRANT`](../../reference/sql/statements/grant.md).
4. [Role membership](./role-membership.md) groups roles: members automatically inherit what the group has been granted.

## The first connection

A freshly initialized server has exactly one role: the superuser `postgres`, with no password. While it has none, it is trusted on local connections, so on the machine that runs `serened` this works immediately:

```sh
psql -h 127.0.0.1 -p 7890 -U postgres
```

[Connect](../../get-started/connect.md) shows the other ways to connect, with connection strings and TLS.

Remote connections are different: a role without a password can never log in over the network. To reach the server remotely, give the superuser a password first — either interactively over a local connection:

```sql
ALTER ROLE postgres PASSWORD 'a-strong-password';
```

or at first boot with the `POSTGRES_PASSWORD` environment variable, which seeds the password when the server directory is created — handy for containers:

```sh
POSTGRES_PASSWORD=a-strong-password serened /data --listen postgres://0.0.0.0:7890
```

From there, create the roles your application needs and grant them exactly the privileges they require — the following pages walk through each layer.

The server directory, the WAL directory, the temporary directory and the location of a tablespace hold passwords, secrets and data. `serened` creates each of them with mode `700`, which lets only its own operating-system user open it, and inside a server directory or a tablespace's location also the directories that hold its files: `wal`, `temp`, `segments`, `backups` and `global`. One that exists keeps the owner and permissions it was given: give `serened` directories only that user can reach (`chmod 700`). Files get the permissions its process umask gives, as with any program.

## See also

- [CREATE ROLE](../../reference/sql/statements/create-role.md) — create a role
- [GRANT](../../reference/sql/statements/grant.md) — grant privileges or membership
- [SET ROLE](../../reference/sql/statements/set-role.md) — act as another role
