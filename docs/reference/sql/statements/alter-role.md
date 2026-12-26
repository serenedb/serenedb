---
redirect_from:
    - /docs/sql/statements/alter_role
title: ALTER ROLE
description: "Change a role's attributes, password or name with ALTER ROLE, and store default settings for its sessions with ALTER ROLE ... SET."
split: headings
sidebar_position: 1
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './alter-role.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `ALTER ROLE` statement changes an existing role: its attributes (`LOGIN`, `CREATEDB`, …), its password, or its name. `ALTER USER` is an alias.

## Examples

Start with a login role:

<SqlLogicTest id="reference/sql/statements/alter-role/example_001" />

Add an attribute:

<SqlLogicTest id="reference/sql/statements/alter-role/example_002" />

Several attributes can be changed in one statement; the `NO`-prefixed form removes an attribute:

<SqlLogicTest id="reference/sql/statements/alter-role/example_003" />

Rotate the password:

<SqlLogicTest id="reference/sql/statements/alter-role/example_004" />

Set a password expiry — after this timestamp, password authentication fails:

<SqlLogicTest id="reference/sql/statements/alter-role/example_005" />

Rename the role:

<SqlLogicTest id="reference/sql/statements/alter-role/example_006" />

Contradictory attributes are rejected:

<SqlLogicTest id="reference/sql/statements/alter-role/example_007" />

Altering a role that does not exist is an error:

<SqlLogicTest id="reference/sql/statements/alter-role/example_008" />

## Notes

- Changing or renaming a role requires the `CREATEROLE` attribute and the `ADMIN` option on that role, which the role that created it has. A superuser needs neither, and every role can change its own password. Only a superuser can grant or remove `SUPERUSER`.
- The [foreign servers](./create-server.md#servers-owned-by-roles-without-superuser) that the role owns follow the rules for their owner: `NOSUPERUSER` is refused while one of them breaks these rules, for example because its options have no password.
- `PASSWORD NULL` removes the stored password, disabling password authentication for the role.
- A new `CONNECTION LIMIT` applies to the logins that follow; sessions already open stay open.
- `SET name = value` stores a parameter default that every new session of the role starts with, before the parameters its client sends, and every run of a [job](./create-job.md#security) that the role owns; `SET name FROM CURRENT` stores the value the parameter has in the current session; `RESET name`, `SET name TO DEFAULT` and `RESET ALL` remove stored defaults. `SET` accepts what the `SET` statement accepts: a parameter it doesn't know is refused with `unrecognized configuration parameter`, unless its name has a dot, and a value that doesn't convert to the parameter's type is refused too. A role may store defaults for itself and a role with `CREATEROLE` and the `ADMIN` option for the roles it administers, but only a superuser may store or `RESET` a parameter that only a superuser may change, and `RESET ALL` by any other role removes only the defaults that role may change. A session applies every stored default, also one that the role may not change with `SET` itself; only a default whose value is not valid is skipped, with a warning.
- `ALTER ROLE name IN DATABASE db SET ...` stores a default for one role in one database, `ALTER ROLE ALL IN DATABASE db SET ...` one for every role in that database, and `ALTER ROLE ALL SET ...` one for every role in every database. A role without `SUPERUSER` that doesn't own the database gets `must be owner of database db` for the second form, and only a superuser may use the third. At login the defaults apply from the widest to the narrowest, each overriding the one before: every role, the database, the role, the role in the database. `pg_db_role_setting` lists them, with `0` for every database or every role. [Defaults for roles and databases](../../../operate/configure.md#defaults-for-roles-and-databases) shows them at work.

## See also

- [CREATE ROLE](./create-role.md) — create a role
- [DROP ROLE](./drop-role.md) — remove roles
- [GRANT](./grant.md) — grant privileges or role membership

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
