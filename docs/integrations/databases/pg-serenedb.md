---
title: "Run PostgreSQL's analytical queries and searches in SereneDB"
sidebar_label: PostgreSQL extension
description: "The PostgreSQL extension pg_serenedb runs analytical queries, text search and vector search on a copy of your PostgreSQL tables in SereneDB, and joins them with files, data lakes and other databases."
sidebar_position: 3
split: headings
---

# Run PostgreSQL's analytical queries and searches in SereneDB

With the extension `pg_serenedb`, a PostgreSQL database hands its analytical queries to SereneDB. Applications keep their connection and their SQL. You create an index with the access method `inverted` on a PostgreSQL table, SereneDB keeps a copy of the columns in it and follows their changes, and PostgreSQL sends it the queries that would take long. The same index can hold [text and vectors](#search) to search. Files, data lakes and other databases that SereneDB reads become foreign tables in PostgreSQL.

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

[Install SereneDB](../../get-started/install/index.md) on the machine of the PostgreSQL server. Then, as a PostgreSQL superuser, create the extension, a foreign server without a host, and an index on each table that SereneDB should answer queries on:

```sql
-- In PostgreSQL:
CREATE EXTENSION pg_serenedb CASCADE;

CREATE SERVER serenedb
    FOREIGN DATA WRAPPER postgres_fdw;

CREATE INDEX customers_serenedb ON customers
    USING inverted (id) INCLUDE (country);

CREATE INDEX orders_serenedb ON orders
    USING inverted (id) INCLUDE (customer, amount);
```

`CASCADE` also creates `postgres_fdw`, which comes with PostgreSQL. The server must be named `serenedb`. [Choose the columns](#columns) says what to put into an index.

PostgreSQL starts the program `serened`, which copies the columns of the indexes, and stops it when PostgreSQL itself stops. When SereneDB fails, PostgreSQL keeps running, answers the queries itself and starts SereneDB again. `CREATE SERVER` fails when PostgreSQL doesn't find `serened` in its `PATH`; [`pg_serenedb.serened`](#settings) names the program in that case. What goes wrong later is in PostgreSQL's log.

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

`DROP SERVER serenedb CASCADE` stops SereneDB and deletes its data directory, with the copies and everything that was created there. So does giving the server a host. When you create the server again, SereneDB builds the indexes again. Drop the server before you drop the database or upgrade PostgreSQL with `pg_upgrade`.

## Use a SereneDB that already runs {#connect}

PostgreSQL connects to SereneDB to run queries, and SereneDB connects to PostgreSQL to copy the tables, so each server must reach the other. In PostgreSQL, create the extension, a foreign server for the SereneDB database, a user mapping with the role to connect as, and an empty publication:

```sql
-- In PostgreSQL:
CREATE EXTENSION pg_serenedb CASCADE;

CREATE SERVER serenedb
    FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'serenedb.example.com', port '7890', dbname 'shop');

CREATE USER MAPPING FOR CURRENT_USER
    SERVER serenedb
    OPTIONS (user 'shop', password 'secret');

CREATE PUBLICATION serenedb;
```

The server takes the connection options of `postgres_fdw`, such as `sslmode`.

In SereneDB, create a subscription in the database that the server names:

```sql
-- In SereneDB:
CREATE SUBSCRIPTION serenedb
    CONNECTION 'host=postgres.example.com port=5432 dbname=shop user=replicator password=secret'
    PUBLICATION serenedb;
```

Then create the indexes in PostgreSQL:

```sql
-- In PostgreSQL:
CREATE INDEX customers_serenedb ON customers
    USING inverted (id) INCLUDE (country);

CREATE INDEX orders_serenedb ON orders
    USING inverted (id) INCLUDE (customer, amount);
```

For each table, `CREATE INDEX` creates a table of the same name in SereneDB and adds a publication, such as `serenedb_16385_742`, to the subscription, which copies the rows and applies every change that commits in PostgreSQL. It needs a role in the user mapping that may create schemas and tables in the SereneDB database and change the subscription. [Subscribe to a PostgreSQL publication](./postgresql.md#subscribe-to-a-postgresql-publication) lists what its user needs in PostgreSQL.

Queries stay in PostgreSQL when the subscription has `origin = none`, or can't be recognized because `track_activities` is off in PostgreSQL.

## Choose the columns {#columns}

SereneDB can answer a query when `inverted` indexes hold all the columns that it reads from a table. Put the columns that queries filter and search by between the first parentheses, and those that they only read into `INCLUDE`. The primary key is always copied.

- The table needs a primary key, which must also be its `REPLICA IDENTITY`, as it is by default.
- `INCLUDE` takes any number of columns. When an index has more than 32 columns in total, `\d` and `pg_dump` show those in `INCLUDE` as `pg_serenedb_include(ROW(...))`.
- An index takes at most 32 columns before `INCLUDE`. Create another index for more.
- Several indexes on a table share one copy. SereneDB copies the table again when you create or drop one of them.
- An index on a partitioned table covers its partitions, also those added later.
- `CREATE INDEX` returns before SereneDB has copied the rows. Until it's done, queries run in PostgreSQL, and searches wait. The copy starts once the transactions that had already changed something on the PostgreSQL server have ended.
- `CREATE INDEX` and `DROP INDEX` fail when SereneDB can't be reached, can't build the index or already has another table with that name, and nothing changes in either server. They can't run after a `SAVEPOINT`.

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
DEBUG:  the query runs in Postgres: table logins has no inverted index
```

## Which queries run in SereneDB

A `SELECT` runs in SereneDB when [indexes hold all the columns](#columns) it reads and its estimated cost reaches [`pg_serenedb.min_cost`](#settings). So does the `SELECT` of `INSERT INTO ... SELECT`, `CREATE TABLE AS`, `CREATE MATERIALIZED VIEW` and `REFRESH MATERIALIZED VIEW`.

The result is the one PostgreSQL would return: it includes everything that committed before the query started. When SereneDB hasn't applied all of it yet, the query waits up to [`pg_serenedb.max_wait`](#settings) and then runs in PostgreSQL. It also runs there when SereneDB can't be reached within 2 seconds, or within the server's option `connect_timeout`, or reports an error before the first row.

A query may read columns of these types: `boolean`, the integer and floating-point types, `numeric` with a precision of at most 38 digits such as `numeric(12, 2)`, `text`, `varchar`, `bytea`, `date`, `time`, `timestamp`, `timestamptz`, `interval`, `uuid`, `json`, `jsonb` and enums, and domains and arrays of them. It may also read `vector` and `halfvec` columns of pgvector.

PostgreSQL runs these queries itself:

- `UPDATE`, `DELETE`, `MERGE` and `SELECT ... FOR UPDATE`.
- Queries on a table that the same transaction has changed, and queries in a `REPEATABLE READ` or `SERIALIZABLE` transaction.
- Queries that read a column of another type, such as `char(n)` or `numeric` without a precision.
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

To search for words, create a [dictionary](#dictionaries), which says how to split a text into words, and name it in the index after the text column. To search for similar vectors, name the vector index to build:

```sql
-- In PostgreSQL:
CREATE TEXT SEARCH DICTIONARY english (
    TEMPLATE = serenedb,
    tokenizer = $$ split_text(case := 'lower') | stem_words('en')
                   WITH (frequency, position, norm) $$
);

CREATE INDEX articles_idx ON articles
    USING inverted (id, title english, body english, embedding hnsw (metric = 'cosine'));
```

PostgreSQL stores only the definition, so writes to the table don't wait for the index.

The operator class after a column says what the index holds:

| Operator class | The index holds | Queries that use it |
| --- | --- | --- |
| none | the values | filters such as `lang = 'en'` |
| the name of a [dictionary](#dictionaries) | what the dictionary makes of a `text` column | `body @@ websearch_to_tsquery('backup')` |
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

`websearch_to_tsquery`, `plainto_tsquery`, `phraseto_tsquery` and `to_tsquery` read their text as they do in PostgreSQL, and `body @@ 'restore backup'` stands for `plainto_tsquery`. `to_tsquery` takes no weights, and `<->` only between words. The dictionary comes from the index, so the configuration in `websearch_to_tsquery('english', ...)` has no effect.

Write the search in the `WHERE` clause of a query on the table, and not in its select list or on the result of a `LIMIT`. `bm25` belongs into the same `SELECT` and takes the `tableoid` of the searched table. It also takes the parameters `k1` and `b`, except on a partitioned table.

SereneDB splits and compares the words, so a search can find other rows than PostgreSQL's own text search:

- A dictionary has the stop words that you give it. Without any, a search for `the backup` needs both words.
- A phrase leaves out the stop words, so with `the` among them, `"restore backup"` also finds `restore the backup`.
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

- An `inverted` index can't be unique and takes no storage parameters.
- When several `inverted` indexes have the same `text` column, a search for words needs the same dictionary in each of them.
- An index can have an expression such as `(lower(title)) english`, and a `WHERE` clause. SereneDB computes them, so they may only use what SereneDB has too.

### Choose how to split text {#dictionaries}

A dictionary with the template `serenedb` takes all of [SereneDB's tokenizers](../../reference/sql/functions/search/tokenizers/index.md). Its option `tokenizer` is what follows `AS` in SereneDB's [`CREATE TEXT SEARCH DICTIONARY`](../../reference/sql/statements/create-text-search-dictionary/index.md): one tokenizer or several joined with `|`, and the [feature flags](../../reference/sql/statements/create-text-search-dictionary/index.md#feature-flags) in `WITH`. Ranking needs `frequency` and `norm`, and phrases need `position`.

The first dictionary here splits codes such as `AB-12` at the hyphen. The second one makes searches such as `name LIKE '%son%'` faster:

```sql
-- In PostgreSQL:
CREATE TEXT SEARCH DICTIONARY codes (
    TEMPLATE = serenedb,
    tokenizer = $$ split_text_csv('-') | normalize_tokens(case := 'lower')
                   WITH (frequency, position, norm) $$
);

CREATE TEXT SEARCH DICTIONARY substrings (
    TEMPLATE = serenedb,
    tokenizer = 'generate_wildcard_ngrams(keyword(), 3)'
);

CREATE INDEX articles_code_idx ON articles USING inverted (code codes);

CREATE INDEX customers_name_idx ON customers USING inverted (name substrings);
```

[Recreate the `english` configuration](../../get-started/migration/postgresql-full-text-search.md#recreate-the-english-configuration) has a tokenizer with the stop words of PostgreSQL.

- `CREATE INDEX` creates the dictionary in SereneDB and reports what is wrong with the tokenizer. It fails when SereneDB has a dictionary of that name of its own in the schema of the table.
- After `ALTER TEXT SEARCH DICTIONARY codes (tokenizer = ...)`, SereneDB copies the tables again whose indexes use the dictionary.
- You can't drop or rename a dictionary that an index uses.
- An index names a dictionary without its schema, so give each of them a name of its own.
- These dictionaries only work in `inverted` indexes, and not in PostgreSQL's own text search.
- When PostgreSQL starts SereneDB, a tokenizer that reads files, such as `remove_stopwords` with `stopwords_path`, needs a dictionary whose owner is a superuser or a member of `pg_read_server_files`. Otherwise, the role in the user mapping needs these privileges in SereneDB.

A name that PostgreSQL has no such dictionary for is that of a dictionary in the schema `public` of SereneDB.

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

Each PostgreSQL user connects to SereneDB as the role in their user mapping, and a mapping for `PUBLIC` serves every user without their own. When PostgreSQL starts SereneDB, it creates a mapping for `PUBLIC`. PostgreSQL checks the user's privileges on the tables as for any query. SereneDB then checks those of the role, which needs `SELECT` on the copies and `USAGE` on their schemas, and must own the subscription or be a member of the role that owns it. The copies belong to the role of the user who created the index.

As in `postgres_fdw`, a user who is not a superuser needs a password in the mapping, and SereneDB must ask for it. A superuser can lift this with the mapping's option `password_required 'false'`.

## Changes to the tables

Queries keep returning the right rows whatever happens to a table in PostgreSQL. After some changes, such as another name of the table or of a copied column, SereneDB copies the table and builds its indexes again, and queries run in PostgreSQL until the copy is complete.

PostgreSQL refuses to change the type of a copied column. Drop the index first and create it again afterwards. To drop such a column, use `DROP COLUMN ... CASCADE`, which also drops the indexes with it.

Don't change the copies in SereneDB, and don't skip a transaction with `ALTER SUBSCRIPTION ... SKIP`: queries return what the copies hold.

## See the state of the copies {#status}

`pg_replication_slots` shows how much write-ahead log PostgreSQL keeps for SereneDB, also while SereneDB is down:

```sql
-- In PostgreSQL:
SELECT slot_name, active, wal_status,
       pg_size_pretty(pg_current_wal_lsn() - confirmed_flush_lsn) AS behind
FROM pg_replication_slots
WHERE slot_name LIKE 'serenedb%';
```

SereneDB lists the copies and counts the errors of the subscription. To read this from PostgreSQL, create a view for the copies in SereneDB and foreign tables:

```sql
-- In SereneDB:
CREATE VIEW copies AS
SELECT c.oid::regclass::text AS table_name, r.srsubstate = 'r' AS is_filled
FROM pg_subscription_rel AS r
JOIN pg_class AS c ON c.oid = r.srrelid;
```

```sql
-- In PostgreSQL:
CREATE FOREIGN TABLE copies (table_name text, is_filled boolean)
SERVER serenedb;

CREATE FOREIGN TABLE copy_errors (subname text, apply_error_count bigint, sync_error_count bigint)
SERVER serenedb
OPTIONS (schema_name 'pg_catalog', table_name 'pg_stat_subscription_stats');

SELECT *
FROM copies;

SELECT *
FROM copy_errors;
```

`apply_error_count` counts failures to apply changes and `sync_error_count` failures to copy a table. The errors themselves are in SereneDB's log.

`EXPLAIN ANALYZE` says why a [query didn't run in SereneDB](#see-where-a-query-ran).

## When something goes wrong {#repair}

The other tables stay in use when one can't be copied, and the extension repairs these cases by itself:

- **A value that SereneDB can't store**, such as `NaN` in a `numeric` column or an infinite `interval`. SereneDB copies the table again with the columns of such types as text. Queries that read one of these columns then run in PostgreSQL, all others in SereneDB. To use the columns in SereneDB again, change the value, then drop the indexes of the table and create them again.
- **Another error with one table.** Queries on the table run in PostgreSQL, and searches on it fail. SereneDB's log says why. SereneDB copies the table again after 10 minutes.
- **A lost replication slot.** While SereneDB is down, PostgreSQL keeps the write-ahead log that SereneDB still has to read. [`pg_serenedb.max_wal_keep_size`](#settings) limits it when PostgreSQL starts SereneDB, and PostgreSQL's own `max_slot_wal_keep_size` otherwise. Beyond the limit, `pg_replication_slots` shows the slot as `lost` or not at all, and SereneDB copies all tables again once it is back.

SereneDB doesn't say which table failed, so tables that changed at about the same time or that were still being copied can be handled the same way.

When PostgreSQL starts SereneDB, it also does these repairs. Otherwise, the next query on such a table starts them, in a background worker of PostgreSQL and with the user mapping of its user. The role in it must own the subscription and the copies in SereneDB.

After you restore PostgreSQL from a backup, the copies may hold rows that the backup lacks. When PostgreSQL starts SereneDB, drop the server `serenedb` and create it again. Otherwise, drop the subscription in SereneDB, create it again as [above](#connect), and then drop and create the indexes.

## Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `pg_serenedb.enabled` | `on` | `off` runs every query on PostgreSQL tables in PostgreSQL. A search with `@@` then follows PostgreSQL's rules and uses none of the `inverted` indexes. |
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
| `pg_serenedb.max_wal_keep_size` | `10240MB` | How much write-ahead log PostgreSQL keeps for the SereneDB that it starts while that one doesn't read it. `-1` sets no limit. |
| `pg_serenedb.memory_limit` | `1024MB` | The memory limit for the data and queries of each SereneDB. |

## Use it in several databases

Each PostgreSQL database has its own extension, server, publication and subscription, and its own database in SereneDB. When PostgreSQL starts SereneDB, the statements above in each database are enough. Otherwise, the names of the replication slots must differ, because the databases of a PostgreSQL server share them. Give the second subscription a slot of its own:

```sql
-- In SereneDB:
CREATE SUBSCRIPTION serenedb
    CONNECTION 'host=postgres.example.com port=5432 dbname=stock user=replicator password=secret'
    PUBLICATION serenedb
    WITH (slot_name = 'serenedb_stock');
```

```sql
-- In PostgreSQL:
ALTER DATABASE stock SET pg_serenedb.slot_name = 'serenedb_stock';
```

## Remove the extension

When SereneDB has a subscription that you created, drop it first. PostgreSQL otherwise keeps the write-ahead log for it:

```sql
-- In SereneDB:
DROP SUBSCRIPTION serenedb;
```

The rest is in PostgreSQL. This also drops the foreign tables on files and on SereneDB's views, and the `inverted` indexes:

```sql
-- In PostgreSQL:
DROP SERVER serenedb CASCADE;

DROP EXTENSION pg_serenedb CASCADE;

DROP PUBLICATION serenedb;
```
