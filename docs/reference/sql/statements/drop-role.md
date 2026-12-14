---
redirect_from:
    - /docs/sql/statements/drop_role
title: DROP ROLE
description: "Remove one or more roles with DROP ROLE or DROP USER, after transferring the objects they own and revoking their grants."
split: headings
sidebar_position: 28
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './drop-role.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `DROP ROLE` statement removes one or more roles. `DROP USER` is an alias. A role that still owns objects or holds privileges on them cannot be dropped — transfer ownership (`ALTER TABLE ... OWNER TO ...`) or revoke the grants first.

## Examples

Given a few roles:

<SqlLogicTest id="reference/sql/statements/drop-role/example_001" />

Drop one:

<SqlLogicTest id="reference/sql/statements/drop-role/example_002" />

Drop several at once:

<SqlLogicTest id="reference/sql/statements/drop-role/example_003" />

`DROP USER` works on any role:

<SqlLogicTest id="reference/sql/statements/drop-role/example_004" />

With `IF EXISTS`, dropping a missing role is not an error:

<SqlLogicTest id="reference/sql/statements/drop-role/example_005" />

Without it, it is:

<SqlLogicTest id="reference/sql/statements/drop-role/example_006" />

## Notes

- Dropping a role requires the `CREATEROLE` attribute and the `ADMIN` option on that role, which the role that created it has. A superuser needs neither. Only a superuser can drop a superuser, and the current user cannot be dropped.
- If the role owns objects or is referenced by grants in any database, `DROP ROLE` fails with `role "..." cannot be dropped because some objects depend on it` and lists the objects that depend on the role. `DROP ROLE` has no `CASCADE`.
- The roles of one `DROP ROLE` are dropped together. Memberships in a listed role, and the memberships a listed role holds, are removed first, so a membership that one listed role granted to another does not stop the drop, whatever order the roles are listed in.
- The same holds between concurrent transactions: a `DROP ROLE` and a transaction that grants to the role or makes it an owner cannot both commit. Whichever commits second fails at `COMMIT` and changes nothing.

## See also

- [CREATE ROLE](./create-role.md) — create a role
- [ALTER ROLE](./alter-role.md) — change a role's attributes
- [REVOKE](./revoke.md) — remove privileges before dropping a role

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
