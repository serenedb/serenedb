---
title: "Run PostgreSQL's analytical queries and searches in SereneDB"
sidebar_label: PostgreSQL extension
description: "The PostgreSQL extension pg_serenedb runs analytical queries, text search and vector search on a copy of your PostgreSQL tables in SereneDB, and joins them with files, data lakes and other databases."
sidebar_position: 3
split: headings
---

# Run PostgreSQL's analytical queries and searches in SereneDB

With the extension `pg_serenedb`, a PostgreSQL database hands its analytical queries to SereneDB. Applications keep their connection and their SQL. SereneDB holds a copy of the tables you choose and follows their changes, and PostgreSQL sends it the queries that would take long. Indexes for [text and vectors](#search) are created in PostgreSQL and searched in SereneDB. Files, data lakes and other databases that SereneDB reads become foreign tables in PostgreSQL.

The extension runs on PostgreSQL 15 to 19. PostgreSQL can [start SereneDB itself](#local) on its own machine, or [use a SereneDB that already runs](#connect), on the same machine or another one. The queries are the same.

## Install the extension

Build the extension from the directory `pg_serenedb` of the [SereneDB repository](https://github.com/serenedb/serenedb). It takes a C compiler and the server headers of your PostgreSQL version, such as the package `postgresql-server-dev-18` on Debian and Ubuntu:

```bash
make -C pg_serenedb install PG_CONFIG=/usr/lib/postgresql/18/bin/pg_config
```

Then add two lines to `postgresql.conf` and restart PostgreSQL:

```ini
wal_level = logical
shared_preload_libraries = 'pg_serenedb'
```

When `wal_level` is `logical` already, a single database can load the extension without a restart. The setting applies to the connections that start after it:

```sql
-- In PostgreSQL:
ALTER DATABASE shop SET session_preload_libraries = 'pg_serenedb';
```

## Let PostgreSQL start SereneDB {#local}

[Install SereneDB](../../get-started/install/index.md) on the machine of the PostgreSQL server. Then, as a PostgreSQL superuser, create the extension, a foreign server without a host, and a publication with the tables to copy:

```sql
-- In PostgreSQL:
CREATE EXTENSION pg_serenedb CASCADE;

CREATE SERVER serenedb
    FOREIGN DATA WRAPPER postgres_fdw;

CREATE PUBLICATION serenedb FOR TABLE customers, orders;
```

`CASCADE` also creates `postgres_fdw`, which comes with PostgreSQL. The server and the publication must be named `serenedb`.

PostgreSQL starts the program `serened`, which copies the tables, and stops it when PostgreSQL itself stops. When SereneDB fails, PostgreSQL keeps running, answers the queries itself and starts SereneDB again. `CREATE SERVER` fails when PostgreSQL doesn't find `serened` in its `PATH`; [`pg_serenedb.serened`](#settings) names the program in that case. What goes wrong later is in PostgreSQL's log.

- **Requirements:** `pg_serenedb` must be in `shared_preload_libraries`. SereneDB reads the changes over PostgreSQL's Unix-domain socket as the operating system user of PostgreSQL, so `pg_hba.conf` must let this user in as a superuser without a password, with `peer` or `trust`.
- **Resources:** SereneDB limits the memory for its data and queries to [`pg_serenedb.memory_limit`](#settings), and the process itself takes some more. It stores the copies in [`pg_serenedb.data_directory`](#settings), next to PostgreSQL's data directory by default. In PostgreSQL's official Docker image from version 18 on, set another directory, such as `/var/lib/postgresql/serenedb`, because PostgreSQL can't write next to its data directory there.
- **Several databases:** every database with such a server has a SereneDB of its own. Each takes one of PostgreSQL's `max_worker_processes`, and all of them together one more. The default is 8, which parallel queries and logical replication share.
- **Users:** every PostgreSQL user can use the copies, with the privileges they have on the tables. Grant `USAGE` on the server with the same care as `pg_read_server_files`: it lets a role read any file that the operating system user of PostgreSQL can read.

To run SQL in this SereneDB, connect on the same machine as the operating system user of PostgreSQL, to the port in the options of the server. It is 7890, or the next one that is free:

```bash
psql -p 7890 -U postgres shop
```

After you install another version of SereneDB, end the processes that look after the old one. PostgreSQL starts them again within seconds, with the new version. If that one can't read the old data, drop the server and create it again:

```sql
-- In PostgreSQL:
SELECT pg_terminate_backend(pid)
FROM pg_stat_activity
WHERE backend_type = 'pg_serenedb';
```

`DROP SERVER serenedb CASCADE` stops SereneDB and deletes its data directory, with the copies and everything that was created there. So does giving the server a host. Drop the server before you drop the database or upgrade PostgreSQL with `pg_upgrade`.

## Use a SereneDB that already runs {#connect}

PostgreSQL connects to SereneDB to run queries, and SereneDB connects to PostgreSQL to copy the tables, so each server must reach the other. In PostgreSQL, create the extension, a foreign server for the SereneDB database, a user mapping with the role to connect as, and a publication with the tables:

```sql
-- In PostgreSQL:
CREATE EXTENSION pg_serenedb CASCADE;

CREATE SERVER serenedb
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'serenedb.example.com', port '7890', dbname 'shop');

CREATE USER MAPPING FOR CURRENT_USER
    SERVER serenedb
    OPTIONS (user 'shop', password 'secret');

CREATE PUBLICATION serenedb FOR TABLE customers, orders;
```

The server takes the connection options of `postgres_fdw`, such as `sslmode`.

In SereneDB, create a subscription in the database that the server names:

```sql
-- In SereneDB:
CREATE SUBSCRIPTION serenedb
    CONNECTION 'host=postgres.example.com port=5432 dbname=shop user=replicator password=secret'
    PUBLICATION serenedb
    WITH (create_tables = true);
```

The subscription creates the tables, copies their rows and applies every change that commits in PostgreSQL. [Subscribe to a PostgreSQL publication](./postgresql.md#subscribe-to-a-postgresql-publication) lists what its user needs in PostgreSQL.

Queries stay in PostgreSQL when the subscription lacks `create_tables = true`, has `origin = none`, is in another database than the server names, or can't be recognized because `track_activities` is off in PostgreSQL. Leave the subscription's `copy_data` on, because queries would miss the rows that SereneDB didn't copy.

## Choose the tables to copy

`CREATE PUBLICATION serenedb FOR ALL TABLES` copies every table. To change the choice, change the publication, and SereneDB follows:

```sql
-- In PostgreSQL:
ALTER PUBLICATION serenedb ADD TABLE visits;
```

PostgreSQL rejects `UPDATE` and `DELETE` on a published table without a primary key, unless `ALTER TABLE ... REPLICA IDENTITY` names a unique index or `FULL`.

## See where a query ran

`EXPLAIN` shows the SQL that SereneDB gets, and `EXPLAIN ANALYZE` also where the query ran:

```sql
-- In PostgreSQL:
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, BUFFERS OFF)
SELECT country, sum(amount) AS total
FROM orders
JOIN customers ON customers.id = orders.customer
GROUP BY country
ORDER BY total DESC;
```

```text
 Custom Scan (SereneDB) (actual rows=3.00 loops=1)
   Remote SQL:  SELECT customers.country AS c1,
     sum(orders.amount) AS c2
    FROM (public.orders
      JOIN public.customers ON ((customers.id = orders.customer)))
   GROUP BY customers.country
   ORDER BY (sum(orders.amount)) DESC
   Ran in: SereneDB
```

For a query that stays in PostgreSQL, a message gives the reason:

```sql
-- In PostgreSQL:
SET client_min_messages = debug1;

SELECT count(*)
FROM logins;
```

```text
DEBUG:  the query runs in Postgres: table logins isn't copied
```

## Which queries run in SereneDB

A `SELECT` runs in SereneDB when all its tables are copied and its estimated cost reaches [`pg_serenedb.min_cost`](#settings). So does the `SELECT` of `INSERT INTO ... SELECT`, `CREATE TABLE AS`, `CREATE MATERIALIZED VIEW` and `REFRESH MATERIALIZED VIEW`.

The result is the one PostgreSQL would return: it includes everything that committed before the query started. When SereneDB hasn't applied all of it yet, the query waits up to [`pg_serenedb.max_wait`](#settings) and then runs in PostgreSQL. It also runs there when SereneDB can't be reached within 2 seconds, or within the server's option `connect_timeout`, or reports an error before the first row.

A query may read columns of these types: `boolean`, the integer and floating-point types, `numeric` with a precision of at most 38 digits such as `numeric(12, 2)`, `text`, `varchar`, `char`, `bytea`, `date`, `time`, `timestamp`, `timestamptz`, `interval`, `uuid`, `json`, `jsonb` and enums, and domains and arrays of them. It may also read `vector` and `halfvec` columns of pgvector.

PostgreSQL runs these queries itself:

- `UPDATE`, `DELETE`, `MERGE` and `SELECT ... FOR UPDATE`.
- Queries on a table that the same transaction has changed, and queries in a `REPEATABLE READ` or `SERIALIZABLE` transaction.
- Queries on a table that is published with a row filter or a column list.
- Queries that read a column of another type, such as `numeric` without a precision.
- Queries on a table with row-level security policies that apply to the user.
- Queries of a user without a user mapping for the server.
- Queries on a standby, or in a database whose encoding isn't `UTF8`.
- Queries that compute the distance to a vector column without a [vector index](#search).
- `SCROLL` cursors, and queries in a function that a parallel query calls.
- Queries that filter, group or aggregate by something SereneDB could compute differently, such as a regular expression, `upper`, a cast from `text` to `date`, a time zone abbreviation like `EST` where a name like `America/New_York` works, or the division and the average of `numeric` values. In the select list of a query, PostgreSQL computes such an expression from the rows that SereneDB returns.

A result that comes from SereneDB can differ from PostgreSQL's in these details:

- A `numeric` value may have more zeros at the end, such as `2.500` for `2.5`.
- The last digits of a floating-point statistic such as `stddev` or `corr` may be others, as they also are between two parallel plans of PostgreSQL.
- `extract` of the year or the epoch of an infinite date returns `NULL` instead of `Infinity`.
- For a date before the year 1, `extract` returns the year one too high, and the date cast to text ends in `(BC)` instead of `BC`.
- PostgreSQL and SereneDB each have their own time zone data. Local times before 1970, and after a country has just changed its rules, can differ between them.
- A query inside a `STABLE` function sees the rows that committed before it started, and not only those that committed before the statement that calls the function.

### Text and collations {#text}

SereneDB compares text byte by byte. When the collation of a column orders text in another way, PostgreSQL sorts the rows that SereneDB returns, and `EXPLAIN` shows `Sorted in: Postgres`. A query that compares such a column with `<` or `>`, or calls `min` or `max` on it, stays in PostgreSQL.

The collations `C` and `C.UTF-8` compare byte by byte too. To let SereneDB sort by a column with another collation, name one of them in the query:

```sql
-- In PostgreSQL:
SELECT name
FROM customers
ORDER BY name COLLATE "C"
LIMIT 10;
```

## Search text and vectors {#search}

An index with the access method `inverted` lets SereneDB search a copied table for words and for similar vectors:

```sql
-- In PostgreSQL:
ALTER PUBLICATION serenedb ADD TABLE articles;

CREATE INDEX articles_idx ON articles
    USING inverted (id, title english, body english, embedding hnsw (metric = 'cosine'));
```

SereneDB builds the index on its copy of the table and keeps it up to date. PostgreSQL stores only the definition, so `CREATE INDEX` returns at once and writes to the table don't wait for the index. While SereneDB builds an index, it applies no changes, and queries wait as they do for any [copy that is behind](#which-queries-run-in-serenedb).

The operator class after a column says what the index holds:

| Operator class | The index holds | Queries that use it |
| --- | --- | --- |
| none | the values | filters such as `lang = 'en'` |
| `english`, `german` and the other languages of PostgreSQL's text search | the words of a `text` column, reduced to their stems | `body @@ websearch_to_tsquery('backup')` |
| `simple` | the words of a `text` column, in lower case | the same |
| `trigrams` | the parts of a `text` column | `title LIKE '%backup%'` |
| `hnsw`, `ivf` | the vectors of a `vector(n)` or `halfvec(n)` column of the extension [pgvector](https://github.com/pgvector/pgvector) | `ORDER BY embedding <=> '[0.1, 0.2, 0.3]' LIMIT 10` |

A vector index needs a `metric`: `cosine` for the operator `<=>`, `l2` for `<->`, `ip` for `<#>` or `l1` for `<+>`. It also takes the options of [SereneDB's vector indexes](../../search/vector-search.md), as in `hnsw (metric = 'cosine', m = 16)`.

Put the columns that a query searches, filters and sorts by into the same index.

### Search for words {#search-words}

Search with PostgreSQL's operator `@@` and rank the rows with [`bm25`](../../reference/sql/functions/search/scoring.md#bm25):

```sql
-- In PostgreSQL:
SELECT id, title
FROM articles
WHERE body @@ websearch_to_tsquery('restore backup -tape')
ORDER BY bm25(articles.tableoid) DESC
LIMIT 10;
```

`websearch_to_tsquery`, `plainto_tsquery`, `phraseto_tsquery` and `to_tsquery` read their text as they do in PostgreSQL, and `body @@ 'restore backup'` stands for `plainto_tsquery`. `to_tsquery` takes no weights, and `<->` only between words. The language comes from the index, so the configuration in `websearch_to_tsquery('english', ...)` has no effect.

Write the search in the `WHERE` clause of a query on the table, and not in its select list or on the result of a `LIMIT`. `bm25` belongs into the same `SELECT` and takes the `tableoid` of the searched table. It also takes the parameters `k1` and `b`, except on a partitioned table.

SereneDB splits and compares the words, so a search can find other rows than PostgreSQL's own text search:

- Only `english` has stop words. With `german`, a search for `das haus` needs both words.
- A phrase leaves out stop words, so `"restore backup"` also finds `restore the backup`.
- `websearch_to_tsquery('restore backup OR snapshot')` needs `restore` and one of the other two words.

PostgreSQL can't search such an index itself. A search therefore runs in SereneDB whatever it costs, and waits until SereneDB has applied everything that committed before it. `statement_timeout` limits the wait. It fails when SereneDB can't be reached, in `UPDATE`, `DELETE` and `SELECT ... FOR UPDATE`, in a `REPEATABLE READ` or `SERIALIZABLE` transaction, and after the same transaction has changed the table. To change the rows that a search finds, collect their keys first:

```sql
-- In PostgreSQL:
CREATE TEMP TABLE obsolete AS
SELECT id
FROM articles
WHERE body @@ 'tape';

DELETE FROM articles
WHERE id IN (SELECT id FROM obsolete);
```

### Find similar vectors {#search-vectors}

Sort by the distance with the operators of pgvector:

```sql
-- In PostgreSQL:
SELECT id, title
FROM articles
ORDER BY embedding <=> '[0.1, 0.2, 0.3]'
LIMIT 10;
```

As with the indexes of pgvector, the result is approximate and leaves out rows without a vector. The distance has the precision of a `real`.

Such a query runs in SereneDB under the same conditions as an analytical one, and in PostgreSQL otherwise. When the column has an index of pgvector too, PostgreSQL usually estimates a low cost and uses that one.

### What an index can hold {#search-limits}

- An `inverted` index can't be unique, and takes no `INCLUDE` columns and no storage parameters.
- When several `inverted` indexes have the same `text` column, a search for words needs a language or `simple` in each of them.
- An index can have an expression such as `(lower(title)) simple`, and a `WHERE` clause. SereneDB computes them, so they may only use what SereneDB has too.
- When SereneDB can't build an index, its log says why. Queries that don't need the index go on.

To split text in another way, create a [text search dictionary](../../reference/sql/statements/create-text-search-dictionary/index.md) in SereneDB, and an operator class of the same name and schema in PostgreSQL:

```sql
-- In SereneDB:
CREATE TEXT SEARCH DICTIONARY codes AS
    split_text_csv('-') | normalize_tokens(case := 'lower')
    WITH (frequency, position, norm);
```

```sql
-- In PostgreSQL:
CREATE OPERATOR CLASS codes
    FOR TYPE text
    USING inverted AS STORAGE text;

CREATE INDEX articles_code_idx ON articles USING inverted (code codes);
```

## Query files, data lakes and other databases {#other-sources}

PostgreSQL can query the [files](../../data/index.md) that SereneDB reads, and join them with copied tables. Create a foreign table with the path as its `table_name`:

```sql
-- In PostgreSQL:
CREATE FOREIGN TABLE ads (country text, spend numeric(12, 2))
    SERVER serenedb
    OPTIONS (table_name 's3://marketing/ads/*.parquet');

SELECT customers.country, sum(ads.spend) AS spend
FROM ads
JOIN customers ON customers.country = ads.country
GROUP BY customers.country;
```

A `table_name` with a `/` is a path when the table has no `schema_name`. List the columns you need, with the types they should have in PostgreSQL. A column whose name in the files is another one takes it as its option `column_name`.

For a data lake table, a table of [another database](./index.md) or the result of a query, create a view in SereneDB:

```sql
-- In SereneDB:
CREATE SCHEMA lake;

CREATE VIEW lake.countries AS
SELECT country, count(*) AS ads
FROM 's3://marketing/ads/*.parquet'
GROUP BY country;
```

Then import the schema into PostgreSQL. The views and tables in it become foreign tables:

```sql
-- In PostgreSQL:
CREATE SCHEMA lake;

IMPORT FOREIGN SCHEMA lake FROM SERVER serenedb INTO lake;

CREATE TABLE countries AS
SELECT *
FROM lake.countries;
```

PostgreSQL has no rows of these tables, so a query on them runs in SereneDB as a whole or fails. It fails when it also reads a PostgreSQL table that isn't copied, and when it is one of those that [PostgreSQL runs itself](#which-queries-run-in-serenedb). A notice then gives the reason, followed by an error such as `syntax error at or near "c1"`. For such a query, load the rows into a PostgreSQL table first, as the last statement above does.

A foreign table on files needs a role in the user mapping that is a superuser of SereneDB or a member of `pg_read_server_files`. For files that take a key, a superuser [creates a secret](../../data/object-storage/credentials.md) in SereneDB. Only superusers read files with it, so for another role a superuser creates a view on the files and grants `SELECT` on it. When PostgreSQL starts SereneDB, the role is a superuser.

## Users and passwords

Each PostgreSQL user connects to SereneDB as the role in their user mapping, and a mapping for `PUBLIC` serves every user without their own. When PostgreSQL starts SereneDB, it creates a mapping for `PUBLIC`. PostgreSQL checks the user's privileges on the tables as for any query. SereneDB then checks those of the role, which needs `SELECT` on the copies and `USAGE` on their schemas. The copies belong to the owner of the subscription.

As in `postgres_fdw`, a user who is not a superuser needs a password in the mapping, and SereneDB must ask for it. A superuser can lift this with the mapping's option `password_required 'false'`.

## Changes to the tables

Queries keep returning the right rows whatever happens to a table in PostgreSQL. After some changes, such as another type of a column or a table added to the publication, SereneDB [copies the table](../../reference/sql/statements/create-subscription.md#created-tables) and builds its indexes again, and queries run in PostgreSQL until the copy is complete.

In SereneDB, you can add more indexes to the copies. Don't change their rows or columns there, and don't skip a transaction with `ALTER SUBSCRIPTION ... SKIP`: queries return what the copies hold.

A value that SereneDB can't store, such as `NaN` in a `numeric` column or an infinite `interval`, stops the subscription with an error in SereneDB's log, and queries stay in PostgreSQL. Change the value, then take the table off the publication and add it again:

```sql
-- In PostgreSQL:
UPDATE orders
SET amount = NULL
WHERE amount = 'NaN';

ALTER PUBLICATION serenedb DROP TABLE orders;

ALTER PUBLICATION serenedb ADD TABLE orders;
```

While SereneDB is down, PostgreSQL keeps the write-ahead log that SereneDB still has to read. `max_slot_wal_keep_size` in `postgresql.conf` limits the disk space it takes. Once PostgreSQL has removed log that SereneDB still had to read, `pg_replication_slots` shows `lost` as the `wal_status` of the slot, and queries stay in PostgreSQL.

Have the tables copied again in that case, and also after you restore PostgreSQL from a backup, because the copies may hold rows that the backup lacks. When PostgreSQL starts SereneDB, drop the server `serenedb` and create it again. Otherwise, replace the subscription:

```sql
-- In SereneDB:
DROP SUBSCRIPTION serenedb;

TRUNCATE articles, customers, orders, visits;

CREATE SUBSCRIPTION serenedb
    CONNECTION 'host=postgres.example.com port=5432 dbname=shop user=replicator password=secret'
    PUBLICATION serenedb
    WITH (create_tables = true);
```

## Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `pg_serenedb.enabled` | `on` | `off` runs every query on copied tables in PostgreSQL. A search with `@@` then follows PostgreSQL's rules and uses none of the `inverted` indexes. |
| `pg_serenedb.min_cost` | `10000` | The cost that PostgreSQL estimates for a query, as `EXPLAIN` shows it, from which the query runs in SereneDB. `0` sends every query that can run there. |
| `pg_serenedb.max_wait` | `200ms` | How long a query waits for SereneDB to apply what committed before it. This takes at least a round trip between the two servers, so allow more time when they are far apart. |
| `pg_serenedb.slot_name` | `serenedb` | The replication slot of the subscription. When PostgreSQL starts SereneDB, it chooses the slot. |

They are set like any PostgreSQL setting, for a session, a user, a database or the server:

```sql
-- In PostgreSQL:
ALTER DATABASE shop SET pg_serenedb.min_cost = 50000;
```

These settings are for the SereneDB that PostgreSQL starts, and are set in `postgresql.conf` or with `ALTER SYSTEM`. The program and the directory apply from the next start of SereneDB, the memory limit once PostgreSQL has reloaded its configuration:

| Setting | Default | Meaning |
| --- | --- | --- |
| `pg_serenedb.serened` | `serened` | The program to start: a path, or a name that PostgreSQL looks up in its `PATH`. |
| `pg_serenedb.data_directory` | `<data_directory>_serenedb` | The directory for the data of SereneDB, outside PostgreSQL's data directory. Each PostgreSQL server needs its own. |
| `pg_serenedb.memory_limit` | `1024MB` | The memory limit for the data and queries of each SereneDB. |

## Use it in several databases

Each PostgreSQL database has its own extension, server, publication and subscription, and its own database in SereneDB. When PostgreSQL starts SereneDB, the three statements in each database are enough. Otherwise, the names of the replication slots must differ, because the databases of a PostgreSQL server share them. Give the second subscription a slot of its own:

```sql
-- In SereneDB:
CREATE SUBSCRIPTION serenedb
    CONNECTION 'host=postgres.example.com port=5432 dbname=stock user=replicator password=secret'
    PUBLICATION serenedb
    WITH (create_tables = true, slot_name = 'serenedb_stock');
```

```sql
-- In PostgreSQL:
ALTER DATABASE stock SET pg_serenedb.slot_name = 'serenedb_stock';
```

Check the `dbname` of each server. When it names the copy of another database of the same PostgreSQL server, the extension notices that only if the user mapping has a superuser of SereneDB or the owner of the subscription.

## Remove the extension

When SereneDB has a subscription that you created, drop it first. PostgreSQL otherwise keeps the write-ahead log for it:

```sql
-- In SereneDB:
DROP SUBSCRIPTION serenedb;
```

The rest is in PostgreSQL. This also drops the foreign tables on files and on SereneDB's views, and the `inverted` indexes:

```sql
-- In PostgreSQL:
DROP PUBLICATION serenedb;

DROP SERVER serenedb CASCADE;

DROP EXTENSION pg_serenedb CASCADE;
```
