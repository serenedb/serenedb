---
title: Advisory Locks
description: "Lock numbers that your applications agree on with pg_advisory_lock and pg_try_advisory_lock, so that only one session at a time migrates a schema or runs a job."
split: headings
sidebar_position: 23
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

An advisory lock is a lock of a number. SereneDB gives the number no meaning: the applications agree on what it stands for, such as "migrating this database". Migration tools take one so that two of them don't run at the same time.

A session either has a lock alone, or it shares the lock with others that also ask to share it. A lock belongs to the current database, so the same number is another lock in another database.

| Function | Description |
| :------- | :---------- |
| `pg_advisory_lock(key)` | Takes the lock alone. Waits as long as another session has it. |
| `pg_advisory_lock_shared(key)` | Takes the lock to share it. Waits as long as another session has it alone. |
| `pg_try_advisory_lock(key)`, `pg_try_advisory_lock_shared(key)` | Take the lock without waiting. Return `true`, or `false` if it isn't free. |
| `pg_advisory_unlock(key)`, `pg_advisory_unlock_shared(key)` | Give the lock back. Return `true`, or `false` with a warning if the session doesn't have it in this way. |
| `pg_advisory_unlock_all()` | Gives back all locks that the session took until it unlocks them. |
| `pg_advisory_xact_lock(key)`, `pg_advisory_xact_lock_shared(key)` | Take the lock until the transaction ends, by waiting. |
| `pg_try_advisory_xact_lock(key)`, `pg_try_advisory_xact_lock_shared(key)` | Take the lock until the transaction ends, without waiting. |
| `hashtext(text)`, `hashtextextended(text, seed)` | A number for a name, as an `INTEGER` or a `BIGINT`: `pg_advisory_lock(hashtext('nightly report'))`. The numbers are the same as in PostgreSQL. |

`key` is one `BIGINT` or two `INTEGER`s: `pg_advisory_lock(42)` or `pg_advisory_lock(1, 42)`. The locks of one number and those of two are different locks.

## Until the session unlocks it

A lock taken by `pg_advisory_lock` stays until the session unlocks it, runs `DISCARD ALL` or ends. A transaction that is rolled back doesn't give it back. A session that takes the same lock twice has to unlock it twice.

<SqlLogicTest id="reference/sql/functions/advisory-locks/session" />

## Until the transaction ends

A lock taken by one of the functions with `xact` in their name goes back when the transaction commits or fails. It can't be unlocked before.

<SqlLogicTest id="reference/sql/functions/advisory-locks/transaction" />

The next statement sees what the previous holder of the lock committed. This also holds in a [`REPEATABLE READ`](../statements/transactions.md#isolation-level) transaction, whose first query fixes what it sees, if that first query takes a lock and reads no table. So take the lock first and alone, as in the example.

## Waiting

A session that waits is served in the order in which the sessions came. [`pg_locks`](../../system-catalogs/pg-catalog.md) lists the locks that sessions have and those that they wait for, and `pg_blocking_pids(pid)` returns the sessions that the session `pid` waits for.

<SqlLogicTest id="reference/sql/functions/advisory-locks/list" />

A wait ends with an error when:

- it takes longer than [`lock_timeout`](../../settings.md) or `statement_timeout`
- someone cancels it with `pg_cancel_backend`
- the sessions would wait for each other forever. The statement that would close the circle fails with `deadlock detected`, and the others go on.

## One lock per row

A query that takes a lock for each row evaluates its conditions for many rows at once. `SELECT id FROM jobs WHERE pg_try_advisory_lock(id) LIMIT 1` can therefore lock more rows than it returns, and the session keeps these locks. Choose the rows first, in a subquery with the `LIMIT` or in a statement of its own:

<SqlLogicTest id="reference/sql/functions/advisory-locks/rows" />
