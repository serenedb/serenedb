---
title: Indexes and Tuning
sidebar_position: 5
split: headings
---

# Indexes and Tuning

SereneDB serves approximate nearest neighbor search from an [inverted index](../../sql/indexes/inverted/index.md) with an `ivf` or `hnsw` operator class on the `FLOAT[N]` embedding column:

```sql
CREATE INDEX idx ON tbl USING inverted (embedding ivf (metric = 'cosine', quant = 'sq8'));
CREATE INDEX idx ON tbl USING inverted (embedding hnsw (metric = 'cosine', m = 32));
```

This page covers the classes that describe that index, the store methods that build and drop it, the session settings that tune a query, and the configuration that decides which metadata joins the index so [filters](./filtering.md) are index-covered.

| Symbol | Purpose |
| :--- | :--- |
| [`DistanceStrategy`](#distancestrategy) | Which distance measure to use, and the SQL it maps to. |
| [`IVFIndex`](#ivfindex) | An IVF index: the vectors partitioned into clusters. |
| [`HNSWIndex`](#hnswindex) | An HNSW index: a graph of the vectors, walked with filters applied. |
| [`IVFQueryOptions`](#ivfqueryoptions) | Per-query recall/latency tuning for an IVF index. |
| [`HNSWQueryOptions`](#hnswqueryoptions) | Per-query tuning for an HNSW index, filtered searches included. |
| [`MetadataIndexConfig`](#metadataindexconfig) | Which metadata joins the index. |
| [`MetadataColumnIndex`](#metadatacolumnindex) | One typed metadata column to index. |
| [`JsonFieldIndex`](#jsonfieldindex) | One JSON metadata sub-field to index. |
| [`apply_vector_index()`](#apply_vector_index) and friends | Build, drop and inspect the index. |
| [Index statistics](#statistics) | Kept current by SereneDB, with nothing to run. |

## One index per collection {#one-index}

A store has exactly **one** inverted index, and its name is derived from the table: `<table_name>langchainvectorindex`. It is not configurable -- the store always knows the name without you tracking it. That single index is either vector-only, or the combined content + embedding index used for [hybrid search](./hybrid-search.md), and its vector part is either [IVF](#ivfindex) or [HNSW](#hnswindex).

Whether it exists changes how a [dense search](./vector-store.md#dense) is executed. SereneDB routes an `ORDER BY embedding <op> query LIMIT k` through the vector index only when the query selects *from the index by name*; querying the base table scans every row. So the store reads from the index when it is there and falls back to an exact scan when it is not -- correct either way, just slower without the index.

:::caution
The store checks for the index and its type once, on the first search, and caches the answer. The cache is updated by [`apply_vector_index()`](#apply_vector_index) and [`drop_vector_index()`](#drop_vector_index), but not by anything happening outside the store. If you create the index with raw SQL after a search has already run, that store instance keeps scanning the table -- build the index through the store, or create a fresh one.
:::

## `DistanceStrategy` {#distancestrategy}

The distance measure a store searches with, passed as `distance_strategy` to the store factory. Each member bundles the query operator, the named SQL function, and the `metric` a vector index must be built with for that operator to accelerate.

| Member | `.operator` | `.search_function` | `.index_metric` | Measure |
| :--- | :--- | :--- | :--- | :--- |
| `EUCLIDEAN` | `<->` | `l2_distance` | `l2` | Euclidean (L2) |
| `COSINE_DISTANCE` | `<=>` | `cosine_distance` | `cosine` | Cosine distance -- the default |
| `INNER_PRODUCT` | `<#>` | `negative_inner_product` | `ip` | Negated inner product |
| `MANHATTAN` | `<+>` | `l1_distance` | `l1` | Manhattan (L1) |

`DEFAULT_DISTANCE_STRATEGY` is `COSINE_DISTANCE`.

`INNER_PRODUCT` reports the **negative** inner product, so smaller still means more similar and the value behaves like a true distance throughout the API -- which is why LangChain's max-inner-product relevance helper applies unchanged.

The index metric has to match the operator the query uses, or the index cannot accelerate the search. You never wire that up by hand: the store overwrites the index's `distance_strategy` with its own when building -- see [`apply_vector_index()`](#apply_vector_index).

## `IVFIndex` {#ivfindex}

The IVF index configuration. Every field is optional.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index_type` | `str` | `"ivf"` | Identifies the index kind. Leave it alone. |
| `distance_strategy` | `DistanceStrategy` | `COSINE_DISTANCE` | Determines the emitted `metric`. Overwritten by the store when building. |
| `partial_indexes` | `Optional[list[str]]` | `None` | Not supported -- a non-empty value raises. |
| `quant` | `Optional[str]` | `None` | Vector quantization: `"sq8"`, `"sq4"`, `"usq8"`, `"usq4"`, `"fp16"`, `"bf16"`, `"pq"`, `"rabitq"`, `"tq"`, `"bq"`, `"osq"`, or `"none"` for full precision. `None` leaves it to SereneDB, which quantizes `l2`, `ip` and `cosine` indexes with `sq8`. `l1` indexes are never quantized, and `"rabitq"` requires `l2` or `ip`. |
| `pq_m` | `Optional[int]` | `None` | Number of PQ sub-quantizers; must divide the vector dimension. Valid only with `quant="pq"`. |
| `nb_bits` | `Optional[float]` | `None` | Bits per dimension for `"tq"`, `"bq"` and `"osq"` (`"tq"` and `"bq"` also accept `1.5`), or the extra magnitude bits for `"rabitq"`, 1-9. |
| `query_bits` | `Optional[int]` | `None` | Bits used to encode the query vector. Valid only with `quant="bq"` or `quant="osq"`. |
| `rabitq_bits` | `Optional[int]` | `None` | **Deprecated** -- use `nb_bits`. Sent as `nb_bits` with a `DeprecationWarning`; giving both with different values raises `ValueError`. |
| `compression` | `Optional[bool]` | `None` | `False` stores index vectors uncompressed. The database default is `True`. |

**How it works.** A field left `None` is omitted from the DDL, so SereneDB applies its own default -- including the number of coarse clusters, which is auto-scaled from the row count, and the quantization. `index_options()` renders the operator-class spec:

```python
IVFIndex().index_options()
# "ivf (metric = 'cosine')"

IVFIndex(
    distance_strategy=DistanceStrategy.EUCLIDEAN, quant="sq8", compression=False
).index_options()
# "ivf (metric = 'l2', quant = 'sq8', compression = false)"

IVFIndex(quant="bq", nb_bits=1.5, query_bits=4).index_options()
# "ivf (metric = 'cosine', quant = 'bq', nb_bits = 1.5, query_bits = 4)"
```

Option combinations are validated by the database at `CREATE INDEX` time, not in Python, so an invalid pairing surfaces as a SereneDB error. `partial_indexes` is the exception -- the integration does not build [partial indexes](../../sql/statements/create_index/inverted.md#partial-indexes), so a non-empty value raises immediately.

`get_index_metric()` returns the metric string the current `distance_strategy` implies.

See [Quantization](../../sql/indexes/inverted/vector-search.md#quantization) for the recall/memory trade-offs and which metrics each quantizer supports, and [Re-scoring](../../sql/indexes/inverted/vector-search.md#rescoring) for how `rescore_width` in [`IVFQueryOptions`](#ivfqueryoptions) recovers the recall a quantized index loses.

## `HNSWIndex` {#hnswindex}

The HNSW index configuration. Where IVF scans the clusters nearest the query, HNSW builds a graph of the vectors and walks it toward the query. A [metadata filter](./filtering.md) is applied during the walk, so a filtered search keeps returning `k` results as long as `k` rows pass the filter, however selective it is -- see [Filtered search](../../sql/indexes/inverted/vector-search.md#filtered-search). Every field is optional.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index_type` | `str` | `"hnsw"` | Identifies the index kind. Leave it alone. |
| `distance_strategy` | `DistanceStrategy` | `COSINE_DISTANCE` | Determines the emitted `metric`. Overwritten by the store when building. |
| `partial_indexes` | `Optional[list[str]]` | `None` | Not supported -- a non-empty value raises. |
| `m` | `Optional[int]` | `None` | Neighbours kept per vector in the graph, at least 2. SereneDB's default is 32; larger values improve recall and use more memory. |
| `ef_construction` | `Optional[int]` | `None` | Candidate-list size while building the graph, at least `m`. SereneDB's default is 200; larger values build a better graph, more slowly. It does not affect query time. |
| `quant` | `Optional[str]` | `None` | Vector quantization, with the same values as for [`IVFIndex`](#ivfindex). |
| `pq_m` | `Optional[int]` | `None` | Number of PQ sub-quantizers; must divide the vector dimension. Valid only with `quant="pq"`. |
| `nb_bits` | `Optional[float]` | `None` | As for [`IVFIndex`](#ivfindex). |
| `query_bits` | `Optional[int]` | `None` | As for [`IVFIndex`](#ivfindex). |
| `compression` | `Optional[bool]` | `None` | `False` stores index vectors uncompressed. The database default is `True`. |

As with `IVFIndex`, a field left `None` is omitted from the DDL, and option combinations are validated by the database at `CREATE INDEX` time:

```python
HNSWIndex().index_options()
# "hnsw (metric = 'cosine')"

HNSWIndex(
    distance_strategy=DistanceStrategy.EUCLIDEAN, m=16, ef_construction=64
).index_options()
# "hnsw (metric = 'l2', m = 16, ef_construction = 64)"
```

`HNSWIndex` has no `rabitq_bits`; use `nb_bits`. Tune its queries with [`HNSWQueryOptions`](#hnswqueryoptions). See [HNSW](../../sql/indexes/inverted/vector-search.md#hnsw) for how the graph is built and searched.

## Building and dropping the index {#index-lifecycle}

These are methods on the vector store. Each has an `a`-prefixed async form on [`AsyncSereneDBVectorStore`](./async.md).

### `apply_vector_index()` / `aapply_vector_index()` {#apply_vector_index}

```python
store.apply_vector_index(index, *, concurrently=False)
```

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index` | `BaseIndex` | -- | The index to build: an [`IVFIndex`](#ivfindex) or an [`HNSWIndex`](#hnswindex). |
| `concurrently` | `bool` | `False` | Accepted for API parity and **ignored** -- never emitted in the DDL. |

Creates the collection's single index on the embedding column. This always builds a **plain vector** index -- it does not consult the store's `hybrid_search_config`, so for the combined full-text + vector index use [`apply_hybrid_search_index()`](#apply_hybrid_search_index).

Metadata entries from the store's [`metadata_index`](#metadata-index) are appended to the index in the same statement.

```python
store.apply_vector_index(IVFIndex(quant="sq8"))
# or
store.apply_vector_index(HNSWIndex(m=16))
```

A collection has one index at a time, so the call fails with SereneDB's `relation "<index name>" already exists` error when the collection already has one. To change the index type or its options, call [`drop_vector_index()`](#drop_vector_index) first.

To remove an index, call [`drop_vector_index()`](#drop_vector_index).

:::caution
This method **mutates the index object you pass in**: `index.distance_strategy` is overwritten with the store's strategy, so the index metric always matches the query operator. Do not reuse one index instance across stores with different strategies and expect it to keep its own.
:::

### `apply_hybrid_search_index()` / `aapply_hybrid_search_index()` {#apply_hybrid_search_index}

```python
store.apply_hybrid_search_index(index=None, *, index_config=None, concurrently=False)
```

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index` | `Optional[BaseIndex]` | `None` | Vector configuration for the combined index: an `IVFIndex` or an `HNSWIndex`. Defaults to a plain `IVFIndex` using the store's distance strategy. |
| `index_config` | `Optional[HybridIndexConfig]` | `None` | The text search dictionary for the content column. Defaults to [`HybridIndexConfig()`](./hybrid-search.md#hybridindexconfig). |
| `concurrently` | `bool` | `False` | Ignored. |

Builds one combined index over the content column (analyzed for BM25 with `index_config`'s dictionary) and the embedding column, with the id column stored via `INCLUDE` so the lexical branch can return it. This is the only method that creates a hybrid index.

It does not require the store to carry a `HybridSearchConfig` -- building the index and configuring how queries fuse are independent, so you can create the index from any store over the table. Both arguments are optional:

```python
store.apply_hybrid_search_index()                            # default IVF + default dictionary
store.apply_hybrid_search_index(IVFIndex(quant="sq8"))       # quantized combined index
store.apply_hybrid_search_index(HNSWIndex())                 # HNSW for the vector side
store.apply_hybrid_search_index(
    index_config=HybridIndexConfig(dictionary_name="my_dict")
)
```

On the async class, `index_config` and `concurrently` are positional-or-keyword; on the sync wrapper they are keyword-only.

:::caution
The statement is `CREATE INDEX IF NOT EXISTS`, so when the collection already has an index -- a vector-only one included -- the call keeps that index and builds nothing, without an error. To turn a vector-only collection into a hybrid one, call [`drop_vector_index()`](#drop_vector_index) first.
:::

### `drop_vector_index()` / `adrop_vector_index()` {#drop_vector_index}

```python
store.drop_vector_index()
```

Issues `DROP INDEX IF EXISTS` for the derived index name. Subsequent dense searches fall back to an exact scan; hybrid searches fail, since they have no fallback.

### `reindex()` / `areindex()` {#reindex}

```python
store.reindex()  # raises NotImplementedError
```

Rebuilding the store's index in place is not supported: the method raises `NotImplementedError`:

```text
SereneDB REINDEX currently supports views only, not the store's base table, so
reindexing in place is not available yet. Drop and recreate the index instead
(drop_vector_index + apply_vector_index).
```

SereneDB's [`REINDEX`](../../sql/indexes/inverted/views.md#refreshing-the-index) applies to view-backed indexes, where it runs a refresh pass against the view's source. A vector store lives in a base table, so there is nothing for it to act on here. The method exists, and raises rather than silently doing something else, so that the intent is unambiguous.

To rebuild the index, drop it and apply it again:

```python
store.drop_vector_index()
store.apply_vector_index(IVFIndex())
```

See [`drop_vector_index()`](#drop_vector_index) and [`apply_vector_index()`](#apply_vector_index).

### Index statistics {#statistics}

Relevance scoring and query planning use statistics that SereneDB keeps current as rows are written and compacted, so they need no recomputing after a shift in data distribution, and the integration has nothing to wrap. See [Manual maintenance with `VACUUM`](../../sql/indexes/inverted/maintenance.md#manual-maintenance-with-vacuum) for the operations a table does accept.

### `is_valid_index()` {#is_valid_index}

```python
store.is_valid_index()  # -> bool
```

Probes `pg_indexes` for the derived index name and returns whether it exists. Note that this method has no `a` prefix on the async class either -- it is `await store.is_valid_index()` there.

## `IVFQueryOptions` {#ivfqueryoptions}

Per-query IVF tuning, passed once as `index_query_options` to the store factory and applied as `SET LOCAL` on the connection running each search -- dense and hybrid alike.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `nprobe` | `Optional[int]` | `None` | IVF cluster lists scanned per query, as `sdb_ivf_search_nprobe`. Higher means better recall and slower queries. |
| `rescore_width` | `Optional[float]` | `None` | For a **quantized** index, as `sdb_ann_rescore_width`: a candidate is re-read at full precision while its code score plus `rescore_width` times the code's estimated error could still beat the `k`-th best exact score. Larger values rescore more candidates and miss fewer neighbours; `0` answers from the codes; ignored for unquantized indexes. |

A field left `None` is omitted, so SereneDB's own default applies (`-1` for both, which lets the engine choose).

```python
from langchain_serenedb import IVFQueryOptions

store = SereneDBVectorStore.create_sync(
    engine, embeddings, "my_docs", index_query_options=IVFQueryOptions(nprobe=32)
)
```

`to_parameter()` returns the setting bodies that get emitted:

```python
IVFQueryOptions().to_parameter()                            # []
IVFQueryOptions(nprobe=10, rescore_width=3).to_parameter()  # ["sdb_ivf_search_nprobe = 10", "sdb_ann_rescore_width = 3"]
```

`to_string()` is **deprecated** -- it joins the same values with `"; "` and emits a `DeprecationWarning`. Use `to_parameter()`.

See [Session settings](../../sql/indexes/inverted/maintenance.md#session-settings) for the full list of `sdb_` settings, including ones this class does not cover.

## `HNSWQueryOptions` {#hnswqueryoptions}

Per-query HNSW tuning, passed and applied the same way as [`IVFQueryOptions`](#ivfqueryoptions).

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `ef_search` | `Optional[int]` | `None` | Candidate-list size of the graph search, as `sdb_hnsw_ef_search`. Higher means better recall and slower queries; `-1` lets SereneDB choose the larger of the index's `ef_construction` and the query's `k`. |
| `rescore_width` | `Optional[float]` | `None` | As in [`IVFQueryOptions`](#ivfqueryoptions): how many candidates of a **quantized** index are re-read at full precision, as `sdb_ann_rescore_width`. |
| `filter_mode` | `Optional[str]` | `None` | How a search with a metadata filter treats rows the filter rejects, as `sdb_hnsw_filter_mode`: `"scan"`, `"walk"`, `"prune"`, `"twohop"` or `"bridge"`. SereneDB's default, `"auto"`, picks per segment. |
| `column_filter` | `Optional[str]` | `None` | Whether a filter on an `INCLUDE`d column is evaluated before the walk (`"fold"`) or per row during it (`"read"`), as `sdb_hnsw_column_filter`. SereneDB's default, `"auto"`, picks per segment. |

Every row a filtered search returns passes the filter, whatever the mode; the modes differ in speed and, except for the exact `"scan"`, in which near neighbours are found. A forced `filter_mode` or `column_filter` applies to every search the store runs, so leave them unset unless you are measuring. Both accept bare words only -- anything else raises `ValueError` -- and the database decides which words are valid. See [Filtered search](../../sql/indexes/inverted/vector-search.md#filtered-search).

```python
from langchain_serenedb import HNSWQueryOptions

HNSWQueryOptions(ef_search=128, filter_mode="scan").to_parameter()
# ["sdb_hnsw_ef_search = 128", "sdb_hnsw_filter_mode = 'scan'"]
```

`to_string()` is deprecated here too.

## Query options and the index type {#query-options-index-type}

Each options class tunes one index type, and SereneDB ignores settings for the other type without an error. So that tuning never silently does nothing, a search raises `ValueError` when the store's `index_query_options` are for a different type than the collection's index:

```text
ValueError: IVFQueryOptions tunes IVF indexes, but the index of collection 'my_docs' (my_docslangchainvectorindex) is HNSW. Pass query options for HNSW indexes as index_query_options.
```

The check runs on every search, against the index the store found. A collection without an index searches by exact scan, and its searches do not raise.

## Metadata index configuration {#metadata-index}

Which metadata joins the inverted index decides whether a [metadata filter](./filtering.md) is evaluated during the index scan or as a post-filter. The configuration is read on two sides: [`init_vectorstore_table()`](./engine.md#init_vectorstore_table) and [`apply_vector_index()`](#apply_vector_index) use it to build the index entries, and the store's filter translator uses it to build matching query expressions.

The store's copy is consulted one field at a time, so it can be a subset of what the index actually covers -- declare the fields this store filters on, with the same types the index used. See [Making filters index-covered](./filtering.md#pushdown) for what changes when a field is omitted or its type disagrees.

### `MetadataIndexConfig` {#metadataindexconfig}

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `columns` | `Optional[list[MetadataColumnIndex]]` | `None` | `None` indexes **all** declared metadata columns verbatim. An explicit list narrows that; an empty list indexes none. |
| `json_fields` | `list[JsonFieldIndex]` | `[]` | JSON metadata sub-fields to index. None by default. |

```python
from langchain_serenedb import (
    JsonFieldIndex,
    MetadataColumnIndex,
    MetadataIndexConfig,
)

metadata_index = MetadataIndexConfig(
    columns=[
        MetadataColumnIndex("category"),                          # verbatim: =, IN, range
        MetadataColumnIndex("title", dictionary="langchain_fts_dict"),  # analyzed: full-text
    ],
    json_fields=[JsonFieldIndex("attrs.brand", "TEXT")],
)
```

When the column set is auto-derived (`metadata_index` is `None`, or its `columns` is `None`), a column whose declared type is not in `INDEXABLE_METADATA_TYPES` is **silently skipped**, so an auto-built index can never fail at `CREATE INDEX`. Explicitly listed columns are never filtered -- there the database decides, and an unindexable entry surfaces its DDL error.

`INDEXABLE_METADATA_TYPES` holds the character, integer, boolean, floating-point, date/time, binary and `JSON` families. SereneDB rejects `INTERVAL` and `VARIANT` columns in an inverted index. It accepts `NUMERIC` / `DECIMAL`, `HUGEINT` and `UUID`, but the default set leaves them out too; list such a column in `columns` to index it.

Requesting `json_fields` on a store with no JSON metadata column raises `ValueError("Cannot index JSON metadata fields: the store has no JSON metadata column (store_metadata=False).")`.

### `MetadataColumnIndex` {#metadatacolumnindex}

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `name` | `str` | -- | Metadata column to add to the index. |
| `dictionary` | `Optional[str]` | `None` | Text search dictionary to analyze the column with. |

`dictionary=None` indexes the column **verbatim** -- one token per whole value -- which is what lets plain `=`, `IN` and range filters be served by the index scan. Attaching a dictionary analyzes the column for full-text instead: that enables the [full-text operators](./filtering.md#full-text) on it, but defeats plain-equality pushdown, since such queries then need the `@@` operator. The dictionary must already exist; the integration only creates the one named in a [`HybridSearchConfig`](./hybrid-search.md#dictionary).

### `JsonFieldIndex` {#jsonfieldindex}

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `field` | `str` | -- | Key, or dotted path such as `"attrs.brand"`, inside the JSON metadata column. |
| `data_type` | `str` | -- | SQL type the sub-field is indexed and queried as: `"TEXT"`, `"INTEGER"`, `"DOUBLE"`, `"BOOLEAN"`, `"DATE"`, ... |
| `dictionary` | `Optional[str]` | `None` | Text search dictionary to analyze the extracted value with. |

`data_type` is not validated in Python -- an unsupported type surfaces the database's error at `CREATE INDEX` time. The value is extracted with `->>`, and for any type other than `TEXT` a `::data_type` cast is applied to **both** the index entry and the query predicate, so the two expressions match byte for byte and the typed comparison pushes into the index scan. Casting only on the query side pushes down but returns wrong results, because the index would be comparing raw string tokens against a typed bound.

Only a `TEXT` declared field can be used with the [full-text operators](./filtering.md#full-text); a cast expression is not a text term.

## Internals {#internals}

:::note
The following are importable from `langchain_serenedb.indexes` but are not exported in `__all__`. They are implementation detail and may change without notice.
:::

| Symbol | What it is |
| :--- | :--- |
| `BaseIndex` | Abstract dataclass behind `IVFIndex` and `HNSWIndex`; the extension point for a new index type. Subclasses implement `index_options()` and inherit `get_index_metric()`. |
| `QueryOptions` | Abstract base of `IVFQueryOptions` and `HNSWQueryOptions`, declaring `to_parameter()`, `to_string()` and the `index_type` the options tune (`None` for any type). |
| `StrategyMixin` | Supplies `operator`, `search_function` and `index_metric` to `DistanceStrategy`. |
| `DEFAULT_DISTANCE_STRATEGY` | `DistanceStrategy.COSINE_DISTANCE`. |
| `DEFAULT_INDEX_NAME_SUFFIX` | `"langchainvectorindex"` -- appended to the table name to derive the index name. |
| `INDEXABLE_METADATA_TYPES` | Frozen set of base SQL types the default metadata index includes. See [Metadata index configuration](#metadata-index). |
| `vector_index_type_from_indexdef()` | Reads the embedding column's operator class, `ivf` or `hnsw`, from a `pg_indexes.indexdef`. |
| `validate_identifier()` | Rejects anything that is not a bare SQL identifier. |
| `build_json_field_selector()` | Renders the `->>` extraction plus cast used identically on the index and query sides. |
| `build_dictionary_ddl()` | Renders the `CREATE TEXT SEARCH DICTIONARY` statement. |
| `build_metadata_index_entries()` | Renders the extra `USING inverted (...)` entries for metadata columns and JSON fields. |
| `build_vector_index_ddl()` | Renders the vector-only `CREATE INDEX`. |
| `build_hybrid_index_ddl()` | Renders the combined content + embedding `CREATE INDEX ... INCLUDE (id)`. |

`BaseIndex` is the one worth knowing about in practice: subclass it and implement `index_options()` if you need to emit an operator-class spec `IVFIndex` and `HNSWIndex` do not cover.

## See also

- [Vector Store](./vector-store.md) · [Metadata Filtering](./filtering.md) · [Hybrid Search](./hybrid-search.md)
- [Vector Search](../../sql/indexes/inverted/vector-search.md) · [Maintenance & Introspection](../../sql/indexes/inverted/maintenance.md)
- [FAQ](./faq.md)
