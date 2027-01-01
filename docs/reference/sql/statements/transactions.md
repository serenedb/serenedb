---
redirect_from:
    - /docs/sql/statements/transactions
title: "Transactions: BEGIN, COMMIT and ROLLBACK"
sidebar_label: Transaction Management
description: "Group statements into a transaction with BEGIN, COMMIT and ROLLBACK, choose READ COMMITTED or REPEATABLE READ, and handle write conflicts."
split: headings
sidebar_position: 41
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB supports [ACID database transactions](https://en.wikipedia.org/wiki/Database_transaction).
Transactions provide isolation, i.e., changes made by a transaction are not visible from concurrent transactions until it is committed.
A transaction can also be aborted, which discards any changes it made so far.

## Statements

SereneDB provides the following statements for transaction management.

### Starting a Transaction

To start a transaction, run:

<SqlLogicTest id="reference/sql/statements/transactions/example_001" />

`BEGIN` takes the modes of the transaction, separated by commas or spaces: its [isolation level](#isolation-level), and `READ ONLY` or `READ WRITE`. A read-only transaction refuses every change:

<SqlLogicTest id="reference/sql/statements/transactions/example_006" />

`SET TRANSACTION` takes the same modes for a transaction that has begun but hasn't run a query, and `SET SESSION CHARACTERISTICS AS TRANSACTION` for the later transactions of the session. `SET LOCAL TRANSACTION` and `SET SESSION TRANSACTION` mean the same as `SET TRANSACTION`. `DEFERRABLE` is accepted and changes nothing.

### Committing a Transaction

You can commit a transaction to make it visible to other transactions and to write it to persistent storage (if using SereneDB in persistent mode).
To commit a transaction, run:

<SqlLogicTest id="reference/sql/statements/transactions/example_002" />

If you are not in an active transaction, `COMMIT` does nothing and warns `there is no transaction in progress`, as in PostgreSQL.

### Rolling Back a Transaction

You can abort a transaction.
This operation, also known as rolling back, will discard any changes the transaction made to the database.
To abort a transaction, run:

<SqlLogicTest id="reference/sql/statements/transactions/example_003" />

You can also use the abort command, which has an identical behavior:

<SqlLogicTest id="reference/sql/statements/transactions/example_004" />

If you are not in an active transaction, `ROLLBACK` and `ABORT` do nothing and warn `there is no transaction in progress`.

A statement that fails inside a transaction aborts the whole transaction: every later statement answers `current transaction is aborted, commands ignored until end of transaction block` until `ROLLBACK` (a `COMMIT` then rolls back as well). There are no savepoints, so no part of the transaction can be kept.

### Starting the Next Transaction at Once

`COMMIT AND CHAIN` and `ROLLBACK AND CHAIN` end the transaction and start the next one, with the same isolation level and the same `READ ONLY` or `READ WRITE`:

<SqlLogicTest id="reference/sql/statements/transactions/chain" />

Outside a transaction they fail. `AND NO CHAIN` is the default.

### Deferred Constraints

`SET CONSTRAINTS` says when the transaction checks the keys and foreign keys declared [`DEFERRABLE`](../constraints.md#deferred-checking): `DEFERRED` at its commit, `IMMEDIATE` after each statement.

```sql
SET CONSTRAINTS { ALL | name [, ...] } { DEFERRED | IMMEDIATE }
```

<SqlLogicTest id="reference/sql/statements/transactions/set_constraints" />

`IMMEDIATE` also checks at once what the transaction has changed so far, which shows an error before the commit:

<SqlLogicTest id="reference/sql/statements/transactions/set_constraints_immediate" />

`ALL` stands for every deferrable constraint. A name stands for the constraints of that name in the first schema of the `search_path` that has one, and can have its schema in front. `DEFERRED` with the name of a constraint that isn't deferrable is an error.

The statement holds until the transaction ends. Outside of a transaction it does nothing and warns `SET CONSTRAINTS can only be used in transaction blocks`.

## Multi-Statement Transactions

When multiple SQL statements are submitted together (e.g., separated by semicolons), they are executed within a single implicit transaction. If any statement fails, all preceding statements in the batch are rolled back. This also applies to a single statement that does the work of many, such as `COPY FROM DATABASE` or `IMPORT DATABASE`.

The whole batch is parsed before its first statement runs, so a syntax error anywhere in it runs none of them. Each statement is then analyzed only after the previous ones ran: `CREATE TABLE t (v INTEGER); ALTER TABLE t ADD COLUMN id SERIAL;` adds the serial column to the table the first statement created.

## Transactions Across Databases

A transaction can write to several databases of the same server, including DDL in each of them and cluster-wide objects such as roles and databases (`CREATE ROLE`, `CREATE DATABASE`, `GRANT`). The commit is atomic across all of them: after a crash, either every database has the transaction's changes or none has.

A transaction that writes to a foreign server, made with [`CREATE SERVER`](./create-server.md) or attached with [`ATTACH`](./attach.md), can't write to anything else: neither to the databases of this server nor to a second foreign server. The statement that tries it fails with `cannot write to two servers in one transaction`. Temporary objects of the session don't count, and a transaction can read from all of them.

## Isolation Level

SereneDB's concurrency model guarantees snapshot isolation. Transactions that violate this isolation level are aborted.

Two of [PostgreSQL's transaction isolation levels](https://www.postgresql.org/docs/current/transaction-iso.html) exist:

-   `REPEATABLE READ`, the default: the transaction reads one snapshot to its end, taken by its first query or change. `SET` and `SHOW` of a setting take none.
-   `READ COMMITTED`: each statement sees the data committed before it started, and the transaction's own changes. From the transaction's first DDL statement on, it keeps one snapshot to its end.

Pick one with `BEGIN ISOLATION LEVEL READ COMMITTED`. `READ UNCOMMITTED` behaves as `READ COMMITTED`, as in PostgreSQL: no transaction reads what another one hasn't committed. `SERIALIZABLE` is refused with `transaction isolation level "serializable" is not supported`.

Two transactions that update or delete the same row conflict: the first to commit wins, and the other fails with `could not serialize access due to concurrent update`, at the latest at its `COMMIT`. Under `READ COMMITTED`, a row conflicts when another transaction committed a change to it after the statement that updated or deleted it started, even if a later statement of the transaction saw that change; PostgreSQL would wait for the other writer and re-check the row instead.

An `INSERT ... ON CONFLICT`, an `INSERT OR REPLACE` or a `MERGE` that inserts a key another transaction committed after the statement's snapshot fails the same way, at the statement or at its `COMMIT`, so a retry sees the row and takes the conflict path. A plain `INSERT` of a key another transaction committed fails with the duplicate key error, which a retry would hit again.

`ALTER TABLE` and `DROP TABLE` wait for the commits that are already writing the table to finish, then change it. A transaction that wrote to the table but commits only after the change fails at `COMMIT` with a serialization failure when the table is gone or its rows lack a column that the change added; a `DELETE`, and rows that have every column, are committed, after a check against the constraints that the change added. PostgreSQL would have made the `ALTER TABLE` wait for that transaction instead. [Rewrites and concurrent changes](./alter-table.md#rewrites-and-concurrent-changes) has the details.

A transaction that changes the indexes, the columns or the constraints of a table, or drops the table, holds it until the transaction commits or rolls back. Such a change from another transaction meanwhile fails at once with `table "<name>" is being changed by another transaction`; retry it once the first transaction ends. [Concurrent changes](./create-index.md#concurrent-changes) lists what holds a table. A rename, `SET (...)`, `OWNER TO`, `SET SCHEMA`, `GRANT`, `REVOKE` or `COMMENT` does not.

Two transactions that change the same object, such as its name, its owner or its privileges, conflict in the same way: the first to commit wins, and the other fails with `could not serialize access due to concurrent update of "<name>"`, at the latest at its `COMMIT`. A transaction also fails when it uses an object that another one dropped meanwhile, or drops one that another began to use.

## Example

We illustrate the use of transactions through a simple example.

<SqlLogicTest id="reference/sql/statements/transactions/example_005" />

The first transaction (inserting “Ada”) was committed but the second (deleting “Ada” and inserting “Bruce”) was aborted.
Therefore, the resulting table will only contain `<'Ada', 52>`.
