---
redirect_from:
    - /docs/clients/langchain-serenedb/indexes
title: Indexes and Tuning
description: "Build and tune the IVF or HNSW index of a langchain-serenedb store. Pick a distance strategy, tune recall per query and choose which metadata the index covers."
sidebar_position: 5
split: headings
---

# Indexes and Tuning

SereneDB serves approximate nearest neighbor search from an [inverted index](../../search/index.md) with an `ivf` or `hnsw` operator class on the `FLOAT[N]` embedding column:

```sql
CREATE INDEX idx ON tbl USING inverted (embedding ivf (metric = 'cosine', quant = 'sq8'));
CREATE INDEX idx ON tbl USING inverted (embedding hnsw (metric = 'cosine', m = 32));
```

[`IVFIndex`](#ivfindex) builds an `ivf` index, which groups the vectors into clusters. [`HNSWIndex`](#hnswindex) builds an `hnsw` index, which links the vectors into a graph. [Vector Search](../../search/vector-search.md) describes both kinds and their options.

This page covers the classes that describe that index, the store methods that build and drop it, the session settings that tune a query, and the configuration that decides which metadata joins the index so [filters](./filtering.md) are index-covered.

| Symbol | Purpose |
| :--- | :--- |
| [`DistanceStrategy`](#distancestrategy) | Which distance measure to use, and the SQL it maps to. |
| [`IVFIndex`](#ivfindex) | The configuration of an IVF index. |
| [`HNSWIndex`](#hnswindex) | The configuration of an HNSW index. |
| [`IVFQueryOptions`](#ivfqueryoptions) | Per-query recall/latency tuning of an IVF index. |
| [`HNSWQueryOptions`](#hnswqueryoptions) | Per-query recall/latency tuning of an HNSW index. |
| [`MetadataIndexConfig`](#metadataindexconfig) | Which metadata joins the index. |
| [`MetadataColumnIndex`](#metadatacolumnindex) | One typed metadata column to index. |
| [`JsonFieldIndex`](#jsonfieldindex) | One JSON metadata sub-field to index. |
| [`apply_vector_index()`](#apply_vector_index) and friends | Build, drop and inspect the index. |
| [Index statistics](#statistics) | Kept current by SereneDB, with nothing to run. |

## One index per collection {#one-index}

A store has exactly **one** inverted index, and its name is derived from the table: `<table_name>langchainvectorindex`. It is not configurable -- the store always knows the name without you tracking it. That single index is either vector-only, or the combined content + embedding index used for [hybrid search](./hybrid-search.md), and its vector part is either [IVF](#ivfindex) or [HNSW](#hnswindex).

Whether it exists changes how a [dense search](./vector-store.md#dense) is executed. With an index built for the store's [distance strategy](#distancestrategy), SereneDB answers an `ORDER BY embedding <op> query LIMIT k` from the index: the search is fast and its answer approximate. Without one, SereneDB computes the distance of every row: the answer is exact, and the search is slower on a large table.

Dense searches also use an index that you create with SQL, whatever its name, as long as its `metric` matches the store's distance strategy. Hybrid searches need the index under the derived name.

:::caution
The store checks for its index and the index's type once, on the first search, and remembers the answer. [`apply_vector_index()`](#apply_vector_index) and [`drop_vector_index()`](#drop_vector_index) update it. If the index is dropped in another way, for example with SQL or through another store object, every dense search of a store that has already used the index fails:

```text
Table with name my_docslangchainvectorindex does not exist!
```

Create the store again, or call one of the two methods on it.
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

The index metric has to match the operator the query uses, or the index cannot accelerate the search. The store's own methods take care of that: they overwrite the index's `distance_strategy` with the store's when building -- see [`apply_vector_index()`](#apply_vector_index). [`init_vectorstore_table()`](./engine.md#index-at-create-time) builds the index before a store exists, so give the index object the same `distance_strategy` as the store there.

## `IVFIndex` {#ivfindex}

The IVF index configuration. Every field is optional.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index_type` | `str` | `"ivf"` | Identifies the index kind. Leave it alone. |
| `distance_strategy` | `DistanceStrategy` | `COSINE_DISTANCE` | Determines the emitted `metric`. Overwritten by the store when building. |
| `partial_indexes` | `Optional[list[str]]` | `None` | Not supported -- a non-empty value raises. |
| `quant` | `Optional[str]` | `None` | Vector quantization: one of the values listed under [Quantization](../../search/vector-search.md#quantization), or `"none"`. The database default is `"sq8"`, and `"none"` for metric `l1`. Quantized modes require metric `l2`, `ip` or `cosine`, and `"rabitq"` requires `l2` or `ip`. |
| `pq_m` | `Optional[int]` | `None` | Number of PQ sub-quantizers; must divide the vector dimension. Valid only with `quant="pq"`. |
| `rabitq_bits` | `Optional[int]` | `None` | RaBitQ bit count, 1-9. Valid only with `quant="rabitq"`. Deprecated: it emits a `DeprecationWarning` and is sent as `nb_bits`. |
| `nb_bits` | `Optional[float]` | `None` | Bit count of the `"rabitq"`, `"tq"`, `"bq"` and `"osq"` modes. [Creating a vector index](../../search/vector-search.md#creating-a-vector-index) lists the values each mode takes. |
| `query_bits` | `Optional[int]` | `None` | Bits used to encode the query vector. Valid only with `quant="bq"` or `quant="osq"`. |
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

Option combinations are validated by the database at `CREATE INDEX` time, not in Python, so an invalid pairing surfaces as a SereneDB error. `partial_indexes` is the exception -- the integration does not build [partial indexes](../../reference/sql/statements/create-index.md#partial-indexes), so a non-empty value raises immediately. A `rabitq_bits` that differs from `nb_bits` raises `ValueError` too, because both set the same option.

`get_index_metric()` returns the metric string the current `distance_strategy` implies.

See [Quantization](../../search/vector-search.md#quantization) for the recall/memory trade-offs, and [Re-scoring](../../search/vector-search.md#rescoring) for how [`rescore_width`](#ivfqueryoptions) recovers the recall a quantized index loses.

## `HNSWIndex` {#hnswindex}

The HNSW index configuration. The store methods and [`init_vectorstore_table()`](./engine.md#init_vectorstore_table) take it in the same places as an `IVFIndex`. Every field is optional, and a field left `None` is omitted from the DDL, so SereneDB applies its own default.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index_type` | `str` | `"hnsw"` | Identifies the index kind. Leave it alone. |
| `distance_strategy` | `DistanceStrategy` | `COSINE_DISTANCE` | Determines the emitted `metric`. Overwritten by the store when building. |
| `partial_indexes` | `Optional[list[str]]` | `None` | Not supported -- a non-empty value raises. |
| `m` | `Optional[int]` | `None` | Neighbours kept for each vector, at least `2`. Higher means better recall and a larger index. The database default is `32`. |
| `ef_construction` | `Optional[int]` | `None` | Beam width while building, at least `m`. Higher means a better graph and a slower build. The database default is `200`. |
| `quant` | `Optional[str]` | `None` | Vector quantization, with the same values and defaults as for [`IVFIndex`](#ivfindex). Quantized modes, `"rabitq"` included, require metric `l2`, `ip` or `cosine`. |
| `pq_m` | `Optional[int]` | `None` | Number of PQ sub-quantizers; must divide the vector dimension. Valid only with `quant="pq"`. |
| `nb_bits` | `Optional[float]` | `None` | Bit count of the `"rabitq"`, `"tq"`, `"bq"` and `"osq"` modes, as for [`IVFIndex`](#ivfindex). |
| `query_bits` | `Optional[int]` | `None` | Bits used to encode the query vector. Valid only with `quant="bq"` or `quant="osq"`. |
| `compression` | `Optional[bool]` | `None` | `False` stores index vectors uncompressed. The database default is `True`. |

```python
HNSWIndex().index_options()
# "hnsw (metric = 'cosine')"

HNSWIndex(m=16, ef_construction=100).index_options()
# "hnsw (metric = 'cosine', m = 16, ef_construction = 100)"
```

The database validates the option combinations at `CREATE INDEX` time here too. `HNSWIndex` has no `rabitq_bits`; use `nb_bits`. Tune its queries with [`HNSWQueryOptions`](#hnswqueryoptions), and see [HNSW](../../search/vector-search.md#hnsw) for what each option trades.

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

To remove an index, call [`drop_vector_index()`](#drop_vector_index). To change the options or the index type, drop the index and build it again, because `apply_vector_index()` fails with `relation "my_docslangchainvectorindex" already exists` while the table has one:

```python
store.drop_vector_index()
store.apply_vector_index(HNSWIndex())
```

:::caution
This method **mutates the index object you pass in**: `index.distance_strategy` is overwritten with the store's strategy, so the index metric always matches the query operator. Do not reuse one index object across stores with different strategies and expect it to keep its own.
:::

### `apply_hybrid_search_index()` / `aapply_hybrid_search_index()` {#apply_hybrid_search_index}

```python
store.apply_hybrid_search_index(index=None, *, index_config=None, concurrently=False)
```

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `index` | `Optional[BaseIndex]` | `None` | Vector configuration for the combined index, an `IVFIndex` or an `HNSWIndex`. Defaults to a plain `IVFIndex` using the store's distance strategy. |
| `index_config` | `Optional[HybridIndexConfig]` | `None` | The text search dictionary for the content column. Defaults to [`HybridIndexConfig()`](./hybrid-search.md#hybridindexconfig). |
| `concurrently` | `bool` | `False` | Ignored. |

Builds one combined index over the content column (analyzed for BM25 with `index_config`'s dictionary) and the embedding column, with the id column stored via `INCLUDE` so the lexical branch can return it. This is the only store method that creates a hybrid index.

It does not require the store to carry a `HybridSearchConfig` -- building the index and configuring how queries fuse are independent, so you can create the index from any store over the table. Both arguments are optional:

```python
store.apply_hybrid_search_index()                            # default IVF + default dictionary
store.apply_hybrid_search_index(IVFIndex(quant="sq4"))       # combined index with smaller codes
store.apply_hybrid_search_index(HNSWIndex())                 # HNSW for the vector side
store.apply_hybrid_search_index(
    index_config=HybridIndexConfig(dictionary_name="my_dict")
)
```

If the table already has the store's index, the method leaves it as it is and raises no error, also when that index covers only the vectors. Call [`drop_vector_index()`](#drop_vector_index) first.

The method overwrites the `distance_strategy` of the index object you pass, as `apply_vector_index()` does.

On the async class, `index_config` and `concurrently` are positional-or-keyword; on the sync wrapper they are keyword-only.

### `drop_vector_index()` / `adrop_vector_index()` {#drop_vector_index}

```python
store.drop_vector_index()
```

Issues `DROP INDEX IF EXISTS` for the derived index name. Subsequent dense searches fall back to an exact scan; hybrid searches fail, since they have no fallback. Other store objects that have already used the index [fail too](#one-index).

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

SereneDB's [`REINDEX`](../../search/views.md#refreshing-the-index) applies to view-backed indexes, where it runs a refresh pass against the view's source. A vector store lives in a base table, so there is nothing for it to act on here. The method exists, and raises rather than silently doing something else, so that the intent is unambiguous.

To rebuild the index, drop it and apply it again:

```python
store.drop_vector_index()
store.apply_vector_index(IVFIndex())
```

See [`drop_vector_index()`](#drop_vector_index) and [`apply_vector_index()`](#apply_vector_index).

### Index statistics {#statistics}

Relevance scoring and query planning use statistics that SereneDB keeps current as rows are written and compacted, so they need no recomputing after a shift in data distribution, and the integration has nothing to wrap. See [Manual maintenance with `VACUUM`](../../search/visibility-and-maintenance.md#manual-maintenance-with-vacuum) for the operations a table does accept.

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

See [Session settings](../../search/visibility-and-maintenance.md#session-settings) for the full list of `sdb_` settings, including ones this class does not cover.

## `HNSWQueryOptions` {#hnswqueryoptions}

Per-query HNSW tuning, passed once as `index_query_options` to the store factory and applied as `SET LOCAL` on the connection running each search -- dense and hybrid alike.

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `ef_search` | `Optional[int]` | `None` | Beam width of the graph search, as `sdb_hnsw_ef_search`. Higher means better recall and slower queries. |
| `rescore_width` | `Optional[float]` | `None` | For a **quantized** index, as `sdb_ann_rescore_width`, with the same meaning as in [`IVFQueryOptions`](#ivfqueryoptions). |
| `filter_mode` | `Optional[str]` | `None` | How a search with a [metadata filter](./filtering.md) walks the graph, as `sdb_hnsw_filter_mode`. The modes are listed under [Filtered search](../../search/vector-search.md#filtered-search). |
| `column_filter` | `Optional[str]` | `None` | How the search tests a filter against the stored values, as `sdb_hnsw_column_filter`. The modes `"auto"`, `"fold"` and `"read"` are described under [Session settings](../../search/visibility-and-maintenance.md#session-settings). |

A field left `None` is omitted, so SereneDB's own default applies: `-1` for the two numbers, which lets the engine choose, and `auto` for the two modes. Leave `filter_mode` and `column_filter` unset unless you are measuring: `auto` picks the mode for each search. Both accept bare words only -- anything else raises `ValueError` -- and the database decides which words are valid.

```python
from langchain_serenedb import HNSWQueryOptions

store = SereneDBVectorStore.create_sync(
    engine, embeddings, "my_docs", index_query_options=HNSWQueryOptions(ef_search=256)
)
```

`to_parameter()` returns the setting bodies that get emitted, and `to_string()` is deprecated here too:

```python
HNSWQueryOptions(ef_search=64, filter_mode="scan").to_parameter()
# ["sdb_hnsw_ef_search = 64", "sdb_hnsw_filter_mode = 'scan'"]
```

## Matching the options to the index {#options-mismatch}

The options class has to match the type of the store's index. With the other class, every search raises `ValueError`:

```text
IVFQueryOptions tunes IVF indexes, but the index of collection 'my_docs' (my_docslangchainvectorindex) is HNSW. Pass query options for HNSW indexes as index_query_options.
```

While the table has no index, both classes are accepted and have no effect.

## Metadata index configuration {#metadata-index}

Which metadata joins the inverted index decides whether the index answers a [metadata filter](./filtering.md) or the search checks it against the stored values of each row. The configuration is read on two sides: [`init_vectorstore_table()`](./engine.md#init_vectorstore_table), [`apply_vector_index()`](#apply_vector_index) and [`apply_hybrid_search_index()`](#apply_hybrid_search_index) use it to build the index entries, and the store's filter translator uses it to build matching query expressions.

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

When the column set is auto-derived (`metadata_index` is `None`, or its `columns` is `None`), a column whose declared base type is not in `INDEXABLE_METADATA_TYPES` is **silently skipped**, so an auto-built index can never fail at `CREATE INDEX`. Explicitly listed columns are never filtered -- there the database decides, and an unindexable entry surfaces its DDL error.

| Column type | Auto-derived | Listed in `columns` |
| :--- | :--- | :--- |
| The character, integer, boolean, floating-point, date/time, binary and `JSON` families | Indexed | Indexed |
| `NUMERIC` / `DECIMAL`, `UBIGINT`, `HUGEINT`, `UUID`, `INET` and arrays | Skipped | Indexed |
| `INTERVAL`, `VARIANT`, `BIT`, enums, `STRUCT`, `MAP` and `UNION` | Skipped | `CREATE INDEX` fails, for example with `Column 'duration' has unsupported type INTERVAL and can not be indexed` |

Building an index with `json_fields` on a store with no JSON metadata column raises `ValueError("Cannot index JSON metadata fields: the store has no JSON metadata column (store_metadata=False).")`.

### `MetadataColumnIndex` {#metadatacolumnindex}

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `name` | `str` | -- | Metadata column to add to the index. |
| `dictionary` | `Optional[str]` | `None` | Text search dictionary to analyze the column with. |

`dictionary=None` indexes the column **verbatim** -- one token per whole value -- which is what lets the index answer the [plain operators](./filtering.md#operators): `=`, `IN`, ranges and the others. Attaching a dictionary analyzes the column for full-text instead: the [full-text operators](./filtering.md#full-text) then match its tokens, but the index does not answer plain comparisons on the column. They still work, on the stored values. The dictionary must already exist, in the table's schema or in `public`; the integration only creates the one named in a [`HybridIndexConfig`](./hybrid-search.md#dictionary).

### `JsonFieldIndex` {#jsonfieldindex}

| Parameter | Type | Default | Meaning |
| :--- | :--- | :--- | :--- |
| `field` | `str` | -- | Key, or dotted path such as `"attrs.brand"`, inside the JSON metadata column. |
| `data_type` | `str` | -- | SQL type the sub-field is indexed and queried as: `"TEXT"`, `"INTEGER"`, `"DOUBLE"`, `"BOOLEAN"`, `"DATE"`, ... |
| `dictionary` | `Optional[str]` | `None` | Text search dictionary to analyze the extracted value with. |

`data_type` is not validated in Python -- an unsupported type surfaces the database's error at `CREATE INDEX` time. The value is extracted with `->>`, and for any type other than `TEXT` a `::data_type` cast is applied to **both** the index entry and the query predicate, so the two expressions match byte for byte and the typed comparison pushes into the index scan. A filter with another type than the index entry still returns the right rows, but the index does not answer it.

A table with such an index rejects values that do not convert to `data_type`. Writing `"abc"` to a field indexed as `INTEGER` fails with `Could not convert string 'abc' to INT32`. Building the index over such a value fails the same way.

Only a `TEXT` declared field can be used with the [full-text operators](./filtering.md#full-text); a cast expression is not a text term.

## Internals {#internals}

:::note
The following are importable from `langchain_serenedb.indexes` but are not exported in `__all__`. They are implementation detail and may change without notice.
:::

| Symbol | What it is |
| :--- | :--- |
| `BaseIndex` | Abstract dataclass behind `IVFIndex` and `HNSWIndex`; the extension point for a new index type. Subclasses implement `index_options()` and inherit `get_index_metric()`. |
| `QueryOptions` | Abstract base of `IVFQueryOptions` and `HNSWQueryOptions`, declaring `to_parameter()` and `to_string()`. Its `index_type` names the index the options are for, or is `None` for options that suit any index. |
| `StrategyMixin` | Supplies `operator`, `search_function` and `index_metric` to `DistanceStrategy`. |
| `DEFAULT_DISTANCE_STRATEGY` | `DistanceStrategy.COSINE_DISTANCE`. |
| `DEFAULT_INDEX_NAME_SUFFIX` | `"langchainvectorindex"` -- appended to the table name to derive the index name. |
| `INDEXABLE_METADATA_TYPES` | Frozen set of base SQL types whose metadata columns join an auto-derived index. |
| `validate_identifier()` | Rejects anything that is not a bare SQL identifier. |
| `build_json_field_selector()` | Renders the `->>` extraction plus cast used identically on the index and query sides. |
| `build_dictionary_ddl()` | Renders the `CREATE TEXT SEARCH DICTIONARY` statement. |
| `build_metadata_index_entries()` | Renders the extra `USING inverted (...)` entries for metadata columns and JSON fields. |
| `build_vector_index_ddl()` | Renders the vector-only `CREATE INDEX`. |
| `build_hybrid_index_ddl()` | Renders the combined content + embedding `CREATE INDEX ... INCLUDE (id)`. |
| `vector_index_type_from_indexdef()` | Reads the index type, `"ivf"` or `"hnsw"`, from an index definition in `pg_indexes`. |

`BaseIndex` is the one worth knowing about in practice: subclass it and implement `index_options()` if you need to emit an operator-class spec that `IVFIndex` and `HNSWIndex` do not cover.

## See also

- [Vector Store](./vector-store.md) · [Metadata Filtering](./filtering.md) · [Hybrid Search](./hybrid-search.md)
- [Vector Search](../../search/vector-search.md) · [Maintenance & Introspection](../../search/visibility-and-maintenance.md)
- [FAQ](./faq.md)
