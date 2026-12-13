---
redirect_from:
    - /docs/clients/langchain-serenedb/engine
title: Engine and Tables
description: "Create a SereneDBEngine for langchain-serenedb from a connection string or a psycopg pool. Then create the vector store table, add its index or drop it."
sidebar_position: 1
split: headings
---

# Engine and Tables

`SereneDBEngine` owns the psycopg 3 connection pool and issues every DDL statement the integration needs. It is the first object you create and the last one you close; a vector store is always built on top of an engine.

| Method | Purpose |
| :--- | :--- |
| [`from_connection_string()`](#from_connection_string) | Build an engine from a libpq connection string. |
| [`from_pool()`](#from_pool) | Wrap an `AsyncConnectionPool` you already own. |
| [`init_vectorstore_table()`](#init_vectorstore_table) | Create the table, and optionally its index, in one call. |
| [`drop_table()`](#drop_table) | Drop the table. |
| [`close()`](#close) | Dispose of the connection pool. |

`init_vectorstore_table()`, `drop_table()` and `close()` come in a synchronous form and an `a`-prefixed asynchronous form; both are documented in one entry. The two factories have one form and are called without `await`.

## Connecting {#connecting}

`SereneDBEngine(...)` cannot be called directly — it raises `Exception("Only create class through 'from_connection_string' or 'from_pool' methods!")`. Use one of the two factories below.

### `from_connection_string()` {#from_connection_string}

```python
SereneDBEngine.from_connection_string(conninfo, *, ignore_db_version=False, **kwargs)
```

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `conninfo` | `str` | — | libpq connection string, e.g. `"host=127.0.0.1 port=7890 user=postgres dbname=postgres"`. |
| `ignore_db_version` | `bool` | `False` | Skip the [server version check](#version-check). |
| `**kwargs` | `Any` | — | Forwarded to `psycopg_pool.AsyncConnectionPool` (`min_size`, `max_size`, `timeout`, …). A nested `kwargs={...}` entry is forwarded to each *connection* instead. |

**How it works.** The first call creates a process-wide background event loop running on a daemon thread; every engine built this way shares it, which is what lets the synchronous API delegate to the async implementation. The pool is constructed with `open=False` and opened on that loop, because an `AsyncConnectionPool` has to be opened from inside the loop that will drive it. The factory then opens it straight away and runs the [server version check](#version-check), so an unreachable server, bad credentials or an unsupported version fail here rather than on the first query. With `ignore_db_version=True` there is nothing to check, and the pool is opened lazily before its first use instead.

An unreachable server and bad credentials both raise `psycopg_pool.PoolTimeout`, after the pool's `timeout` of 30 seconds by default. The reason is in the warnings of the `psycopg.pool` logger.

Per-connection options go in the nested `kwargs` dict. `row_factory` defaults to psycopg's `dict_row` — the integration reads rows as dictionaries, so do not override it: another row factory makes the stores fail with a `TypeError`.

```python
engine = SereneDBEngine.from_connection_string(
    "host=127.0.0.1 port=7890 user=postgres dbname=postgres",
    min_size=2,
    max_size=10,
    kwargs={"application_name": "my-rag-service"},
)
```

The bootstrap superuser `postgres` connects locally without a password while it has none; other roles authenticate with their [role password](../../security/client_authentication.md), which belongs in the connection string.

### `from_pool()` {#from_pool}

```python
SereneDBEngine.from_pool(pool, loop=None, *, ignore_db_version=False)
```

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `pool` | `AsyncConnectionPool` | — | An **already open** psycopg pool. The engine will not open it. |
| `loop` | `Optional[asyncio.AbstractEventLoop]` | `None` | The loop the pool is driven by. Required if you intend to call any synchronous method. |
| `ignore_db_version` | `bool` | `False` | Skip the [server version check](#version-check). |

Use this when your application already manages its own pool — a web framework's lifespan hook, for example — or when an `async` application runs many searches at once. [The event loop model](./async.md#event-loop) explains the second case and has a complete example.

Create the pool with `kwargs={"row_factory": dict_row}`, importing `dict_row` from `psycopg.rows`, because the integration reads rows as dictionaries. With psycopg's default row factory, creating a store fails with `TypeError: tuple indices must be integers or slices, not str`.

`from_pool()` is a plain (non-`async`) method, so it can only wait for the version check when `loop` runs on another thread. When `loop` is `None`, or is the loop you are calling from, the check runs instead just before the engine's first query, and an unsupported server raises there.

:::caution
An engine created with `loop=None` can only be used through the `a`-prefixed methods. Every synchronous method raises `Exception("Engine was initialized without a background loop and cannot call sync methods.")`, and that includes the synchronous store built on it. With a `loop`, synchronous methods work from every thread except the one that runs this loop: there they raise `RuntimeError`, because the call would block the loop it waits for. Call them through `asyncio.to_thread()` or await the `a`-prefixed methods instead. An engine from [`from_connection_string()`](#from_connection_string) has neither restriction.
:::

### Server version check {#version-check}

The integration supports SereneDB **26.12.1** and later. Each engine reads the server's release from `SELECT version()` — which reports, for example, `PostgreSQL 18.6 (SereneDB 26.12.1)` — and raises `UnsupportedServerVersionError` when it is older, or when the reply names no SereneDB release at all (a plain PostgreSQL server, for instance):

```text
UnsupportedServerVersionError: version 26.10.0 is not supported. Minimum supported version is 26.12.1. To disable version check use ignore_db_version=True
```

The check runs once per engine: when the engine is created, or before its first query for an engine from [`from_pool()`](#from_pool) that cannot wait during creation. `UnsupportedServerVersionError` is a `RuntimeError`, importable from `langchain_serenedb`.

Pass `ignore_db_version=True` to either factory to skip the check — for instance, against a development build, which always reports patch level `0`. You then take the risk that some of the SQL the integration generates is rejected or behaves differently on that server.

```python
engine = SereneDBEngine.from_connection_string(
    "host=127.0.0.1 port=7890 user=postgres dbname=postgres",
    ignore_db_version=True,
)
```

Once the check has passed, `engine.server_version` holds the release as a tuple of integers, such as `(26, 12, 1)`. It is `None` before the check runs, and always `None` on an engine created with `ignore_db_version=True`.

## Creating the table {#creating-the-table}

### `init_vectorstore_table()` / `ainit_vectorstore_table()` {#init_vectorstore_table}

```python
engine.init_vectorstore_table(table_name, vector_size, *, schema_name="public", ...)
```

Creates the table a vector store binds to, and optionally its inverted index.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `table_name` | `str` | — | Table to create. |
| `vector_size` | `int` | — | Embedding dimension `N`; the column is declared `FLOAT[N]`. |
| `schema_name` | `str` | `"public"` | Schema for the table, its index and its text search dictionary. |
| `content_column` | `str` | `"content"` | Column holding `Document.page_content`. Declared `TEXT NOT NULL`. |
| `embedding_column` | `str` | `"embedding"` | Column holding the vector. Declared `FLOAT[N] NOT NULL`. |
| `metadata_columns` | `Optional[list[Column \| ColumnDict]]` | `None` | Typed columns broken out of the metadata dict. See [Metadata columns vs the JSON column](#metadata-columns). |
| `metadata_json_column` | `str` | `"langchain_metadata"` | Column holding the remaining metadata as `JSON`. |
| `id_column` | `str \| Column \| ColumnDict` | `"langchain_id"` | Primary key. A plain string means type `UUID` — see [Choosing the id column type](#id-column). |
| `overwrite_existing` | `bool` | `False` | `DROP TABLE IF EXISTS` first, then recreate. Destroys existing data. |
| `if_not_exists` | `bool` | `False` | Emit `CREATE TABLE IF NOT EXISTS` (and `CREATE INDEX IF NOT EXISTS`), making the call idempotent. |
| `store_metadata` | `bool` | `True` | When `False`, no JSON metadata column is created. |
| `vector_index` | `Optional[BaseIndex]` | `None` | Build the ANN index in the same call: an [`IVFIndex`](./indexes.md#ivfindex) or an [`HNSWIndex`](./indexes.md#hnswindex). |
| `hybrid_index_config` | `Optional[HybridIndexConfig]` | `None` | Build the combined full-text + vector index (and its dictionary) in the same call. Build-time only — how queries fuse is set on the store, see [Hybrid Search](./hybrid-search.md). |
| `metadata_index` | `Optional[MetadataIndexConfig]` | `None` | Which metadata columns and JSON sub-fields join the index. |

Only `table_name` and `vector_size` are positional; everything else is keyword-only.

```python
from langchain_serenedb import Column, IVFIndex

engine.init_vectorstore_table(
    "my_docs",
    vector_size=768,
    metadata_columns=[
        Column("category", "TEXT", nullable=False),
        Column("year", "INTEGER"),
    ],
    vector_index=IVFIndex(),
)
```

### `Column` {#column}

A dataclass describing one typed column.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `name` | `str` | — | Column name. Raises `ValueError("Column name must be type string")` otherwise. |
| `data_type` | `str` | — | SQL type, emitted verbatim into the `CREATE TABLE`. Raises `ValueError("Column data_type must be type string")` otherwise. |
| `nullable` | `bool` | `True` | `False` appends `NOT NULL`. |

The `data_type` string is not validated against SereneDB's type list — an unknown type surfaces the database's error at `CREATE TABLE` time.

### `ColumnDict` {#columndict}

A `TypedDict` accepted anywhere a `Column` is, for callers that would rather pass a plain mapping. All three keys are required:

```python
engine.init_vectorstore_table(
    "my_docs",
    768,
    metadata_columns=[{"name": "category", "data_type": "TEXT", "nullable": False}],
)
```

Each key is type-checked at runtime and raises `TypeError("The 'name' field must be a string.")`, `TypeError("The 'data_type' field must be a string.")` or `TypeError("The 'nullable' field must be a boolean.")`.

## Table shape {#table-shape}

The example above generates:

```sql
CREATE TABLE "public"."my_docs"(
  "langchain_id" UUID PRIMARY KEY,
  "content" TEXT NOT NULL,
  "embedding" FLOAT[768] NOT NULL,
  "category" TEXT NOT NULL,
  "year" INTEGER,
  "langchain_metadata" JSON
);
```

On write, any metadata key matching a typed column is pulled out of the dict and bound to that column; whatever is left is serialized into the JSON column. A metadata key with no matching column and no JSON column is dropped. On read the JSON column is loaded first and the typed columns are layered on top, so `Document.metadata` comes back as one flat dict regardless of how the values were stored. `Document.id` is the id column rendered as a string.

### Choosing the id column type {#id-column}

Passing `id_column` as a plain string names the column and declares it `UUID PRIMARY KEY`. Generated ids are UUID4 strings, so the default works as long as you let the store assign them.

:::caution
If you supply your own ids and they are not UUIDs, declare the column accordingly:

```python
from langchain_serenedb import Column

engine.init_vectorstore_table(
    "my_docs", 768, id_column=Column("langchain_id", "VARCHAR", nullable=False)
)
```

A `UUID` column rejects arbitrary strings, so `add_texts(..., ids=["doc-1"])` fails against the default table.
:::

### Metadata columns vs the JSON column {#metadata-columns}

Declaring a metadata key as a typed column buys you a real SQL type (so range comparisons behave like numbers or dates, not strings) and a column the inverted index can cover verbatim. Everything not declared still round-trips through the JSON column, and can still be filtered — see [How a field resolves](./filtering.md#field-resolution).

`store_metadata=False` omits the JSON column entirely. Then only declared metadata columns exist, building an index with `metadata_index.json_fields` raises `ValueError`, and a filter on an undeclared key is emitted as a bare column reference that the database rejects.

### Creating indexes with the table {#index-at-create-time}

An index is built in the same call when either `vector_index` or `hybrid_index_config` is given:

| Arguments | Result |
| :--- | :--- |
| Neither | Table only. Vector search falls back to an exact scan. |
| `vector_index=IVFIndex(...)` or `vector_index=HNSWIndex(...)` | Table plus a vector-only inverted index on the embedding column. |
| `hybrid_index_config=HybridIndexConfig()` | `CREATE TEXT SEARCH DICTIONARY`, then one combined inverted index over the content **and** embedding columns. The vector operator class defaults to `IVFIndex()`. |
| Both | The combined index, using the `vector_index` you passed for the vector operator class. |

To create the table without an index, simply omit both — and to remove an index later, call [`drop_vector_index()`](./indexes.md#drop_vector_index) on the store.

The index is always named `<table_name>langchainvectorindex` and is not configurable; see [One index per collection](./indexes.md#one-index). `metadata_index` selects which metadata joins it, which is what makes metadata filters index-covered — see [Metadata index configuration](./indexes.md#metadata-index).

The index is built for the `distance_strategy` of the index object, which is cosine distance by default. A store that uses another distance strategy needs an index built for that strategy, or its searches compute the distance of every row. Pass the same strategy to both:

```python
from langchain_serenedb import DistanceStrategy, IVFIndex, SereneDBVectorStore

engine.init_vectorstore_table(
    "my_docs",
    vector_size=768,
    vector_index=IVFIndex(distance_strategy=DistanceStrategy.EUCLIDEAN),
)
store = SereneDBVectorStore.create_sync(
    engine, embeddings, "my_docs", distance_strategy=DistanceStrategy.EUCLIDEAN
)
```

With `hybrid_index_config`, pass such a `vector_index` too.

:::note
For a large bulk load, create the index *after* the data is in place: the store writes each document as an upsert, and upserts run [several times slower](../../sql/indexes/inverted/maintenance.md#performance) on an indexed table. Create the table alone, load, then call [`apply_vector_index()`](./indexes.md#apply_vector_index). Creating the index up front is the convenient choice for incremental workloads.
:::

`overwrite_existing=True` drops and recreates the table. `if_not_exists=True` instead makes the call idempotent: the table and index are created only when absent, so re-running keeps existing data. The two are mutually exclusive and raise `ValueError` together.

:::caution
`if_not_exists=True` does **not** reconcile an existing table's shape. If a table with that name already exists, its columns and its index are left exactly as they are, whatever you passed. Use the store's factory ([`create_sync()`](./vector-store.md#create_sync)) to validate that the columns are what you expect.
:::

## Write visibility {#visibility}

A write is visible to every search that starts after its call returns, full-text and vector alike: each write commits, and SereneDB shows a committed row through the table and through its index at once. See [Visibility](../../sql/indexes/inverted/maintenance.md#visibility).

## Dropping and closing {#lifecycle}

### `drop_table()` / `adrop_table()` {#drop_table}

```python
engine.drop_table(table_name, *, schema_name="public")
```

Issues `DROP TABLE IF EXISTS`, which also removes the table's index. It does not drop the text search dictionary created for hybrid search.

### `close()` / `aclose()` {#close}

```python
engine.close()
```

Disposes of the connection pool, also when the pool is your own from [`from_pool()`](#from_pool). The shared background loop and its thread are process-wide and are not shut down — they are daemon threads and do not keep the interpreter alive.

## See also

- [Vector Store](./vector-store.md) — building a store on top of the table
- [Indexes and Tuning](./indexes.md) — building the index after the fact
- [Inverted Index](../../sql/indexes/inverted/index.md) · [Maintenance & Introspection](../../sql/indexes/inverted/maintenance.md)
- [FAQ](./faq.md)
