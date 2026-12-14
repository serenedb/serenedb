---
redirect_from:
    - /docs/sql/statements/create_role
title: CREATE ROLE
description: "Create a role or a login user with CREATE ROLE and CREATE USER, set its password and attributes such as CREATEDB, and add it to other roles."
split: headings
sidebar_position: 14
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './create-role.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE ROLE` statement adds a new role. Roles are cluster-wide: one role exists across every database on the server. A role can own objects, hold privileges granted with [`GRANT`](./grant.md), contain other roles as members, and — if it has the `LOGIN` attribute — connect to the server as a database user.

`CREATE USER` is the same statement, except the new role gets `LOGIN` by default; `CREATE ROLE` defaults to `NOLOGIN`.

`CREATE GROUP` is another name for `CREATE ROLE`, and `USER` a name for its `ROLE` list of members. `DROP GROUP` is `DROP ROLE`, `ALTER GROUP name RENAME TO new_name` renames the role, and `ALTER GROUP name ADD USER member, ...` and `ALTER GROUP name DROP USER member, ...` grant and revoke membership in it, as `GRANT name TO member` and `REVOKE name FROM member` do.

## Examples

Create a role. By default it cannot log in — a plain role is a bundle of privileges to grant to others:

<SqlLogicTest id="reference/sql/statements/create-role/example_001" />

Create a role that can connect, authenticating with a password:

<SqlLogicTest id="reference/sql/statements/create-role/example_002" />

`CREATE USER` implies `LOGIN`:

<SqlLogicTest id="reference/sql/statements/create-role/example_003" />

Give a role the `CREATEDB` and `CREATEROLE` attributes, allowing it to create databases and to manage other roles (the optional `WITH` keyword is noise, as in PostgreSQL):

<SqlLogicTest id="reference/sql/statements/create-role/example_004" />

Set an expiry on the password. After the timestamp passes, password authentication for the role fails:

<SqlLogicTest id="reference/sql/statements/create-role/example_005" />

Make the new role an immediate member of an existing role, inheriting its privileges:

<SqlLogicTest id="reference/sql/statements/create-role/example_006" />

Contradictory attributes are rejected:

<SqlLogicTest id="reference/sql/statements/create-role/example_007" />

Role names are unique across the server:

<SqlLogicTest id="reference/sql/statements/create-role/example_008" />

## Notes

- `SUPERUSER` roles bypass all permission checks. Only a superuser can create another superuser.
- `CONNECTION LIMIT` caps the sessions the role may have open at once, over the PostgreSQL protocol and the HTTP APIs together (`pg_roles.rolconnlimit`); a login beyond it fails with `too many connections for role`. Superusers are not limited.
- `REPLICATION`, `BYPASSRLS`, and `SYSID` are accepted for PostgreSQL compatibility and have no effect.

## See also

- [ALTER ROLE](./alter-role.md) — change a role's attributes or password
- [DROP ROLE](./drop-role.md) — remove roles
- [GRANT](./grant.md) — grant privileges or role membership
- [SET ROLE](./set-role.md) — switch the current role within a session

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
