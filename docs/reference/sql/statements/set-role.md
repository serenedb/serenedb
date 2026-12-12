---
redirect_from:
    - /docs/sql/statements/set_role
title: SET ROLE
description: "Switch the current role of a session with SET ROLE so privilege checks apply to that role, and return to your login role with RESET ROLE."
split: headings
sidebar_position: 37
---

import RailroadDiagram from '@site/src/components/RailroadDiagram';
import RailroadSource from './set-role.diagram.js';

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `SET ROLE` statement switches the current role of the session. Privilege checks then apply to that role instead of the role you authenticated as, also for statements prepared before the switch: `EXECUTE` checks them again against the current role. A superuser can set any role; other users can only set roles they are a member of. `RESET ROLE` (or `SET ROLE DEFAULT`) switches back.

## Examples

Given a role with access to a table:

<SqlLogicTest id="reference/sql/statements/set-role/example_001" />

Switch to it:

<SqlLogicTest id="reference/sql/statements/set-role/example_002" />

`current_user` and `current_role` now report the set role, while `session_user` remains the role that authenticated:

<SqlLogicTest id="reference/sql/statements/set-role/example_003" />

Access checks are made against the current role:

<SqlLogicTest id="reference/sql/statements/set-role/example_004" />

Switch back:

<SqlLogicTest id="reference/sql/statements/set-role/example_005" />

<SqlLogicTest id="reference/sql/statements/set-role/example_006" />

Setting a role that does not exist is an error:

<SqlLogicTest id="reference/sql/statements/set-role/example_007" />

## Notes

- Setting a role you are not a member of fails with `permission denied to set role "..."` (superusers are exempt).
- The switch lasts for the session: until `RESET ROLE`, another `SET ROLE`, `SET SESSION AUTHORIZATION`, `DISCARD ALL`, or disconnect. `RESET ALL` keeps it. `SET LOCAL ROLE` switches only until the current transaction ends, and a `SET ROLE` made in a transaction that rolls back is undone with it. `SET SESSION ROLE` is the same as `SET ROLE`.

## See also

- [GRANT](./grant.md) — grant role membership
- [CREATE ROLE](./create-role.md) — create roles

## Syntax

<RailroadDiagram source={RailroadSource} production="rrdiagram" />
