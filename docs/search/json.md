---
redirect_from:
    - /docs/sql/indexes/inverted/json
    - /docs/cookbook/search/json-search
title: "Index and search JSON fields with SQL"
sidebar_label: Search JSON
description: "Cast JSON to VARIANT and index its sub-fields, nested fields and arrays, then run full-text, exact-match and range queries on them in SQL."
sidebar_position: 11
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";
import DocCallout from "@site/src/components/DocCallout";

# Index and search JSON fields with SQL

Semi-structured JSON documents are indexed and searched the same way as relational columns — by putting their sub-fields into an [inverted index](./index.md). You list the extraction expression of each JSON field you want to search in the index and cast it to a concrete type. The cast decides the behavior: a text cast is analyzed for full-text, a number cast gets range matching, a plain string is an exact keyword and an array casts to match any element. Your query repeats the same extraction expression to hit that indexed path. A `JSON` column that has a dictionary in the index [indexes every path](#indexing-every-path-of-a-json-column) of its documents instead. The only real decision is the storage type: keep the data as raw `JSON` text, or convert it to the shredded [`VARIANT`](../reference/sql/types/variant.md) type.

<DocCallout type="tip">

**Store documents as [`VARIANT`](../reference/sql/types/variant.md) when queries read their fields.** `VARIANT` takes less space than `JSON`, and a field of the rows that an index finds reads more than twice as fast from it. A query that returns whole documents as text is faster on `JSON`: with 100,000 rows found through an index, it took 17 times as long on `VARIANT`. To keep a `JSON` column, index it [as `VARIANT`](#indexing-a-json-column-as-variant) or [as text](#indexing-raw-json-text).

</DocCallout>

## Converting JSON to `VARIANT`

Parse JSON text into a shredded `VARIANT` with a two-step cast — `::JSON` parses, `::VARIANT` shreds:

```sql
'{"host": "web-01", "msg": "disk error"}'::JSON::VARIANT
```

Cast through `JSON` deliberately: a bare `'…'::VARIANT` on a string stores the text as a single string *scalar*, not a structured object, so sub-fields cannot be addressed. Extract a sub-field by name with the `['field']` subscript and cast it to the type you need (`['msg']::VARCHAR`).

## Indexing a `VARIANT` sub-field

You do not index a `VARIANT` column as a whole — index each **sub-field extraction expression** you want to search, cast to a concrete type. The query repeats the same extraction, and any other sub-field still comes back without re-parsing because each is stored as its own column.

The cast is **required, and it carries meaning** — it is not boilerplate. A subscript like `doc['msg']` is itself a `VARIANT` (the type travels with the value), and a `VARIANT` cannot be an index key. Casting to `VARCHAR`, `INTEGER`, `DATE`, … both makes the value indexable *and* chooses how it is indexed — text is analyzed for full-text search, numbers and dates get range matching. The same cast must appear in the query so the planner matches it to the index.

<SqlLogicTest id="search/json/example_001" />

<DocCallout type="info">

A bare `VARIANT` column cannot be an index key (`USING inverted (doc)` raises *"unsupported type VARIANT"*). Index typed sub-field extractions as shown here, or — only if you must search the serialized text — cast the whole value with `(doc::VARCHAR)`.

</DocCallout>

## How each sub-field type is indexed

The **cast type** of the extraction decides how the sub-field behaves in the index — exactly as if that type were a top-level column. One index can mix all of them:

| Sub-field | Extraction expression | Behaviour |
| :--- | :--- | :--- |
| Text | `(doc['title']::VARCHAR) dict` | Analyzed [full-text search](./full-text-search.md) — `@@ 'term'`, phrases, fuzzy |
| Number | `(doc['priority']::INTEGER)` | [Range matching](./full-text-search.md#range-queries) — `ts_between`, `ts_ge`, … |
| Date / timestamp | `(doc['ts']::DATE)` | Range matching on the temporal value |
| Boolean / identifier | `(doc['active']::BOOLEAN)`, `(doc['sku']::VARCHAR)` | Verbatim (exact) match when no dictionary is attached |
| Array | `(doc['tags']::VARCHAR[]) dict` | Any-element match — a row matches if **any** element matches (see [Indexing arrays](./what-to-index.md#indexing-arrays)) |
| Nested | `(doc['nested']['region']::VARCHAR)` | Address any depth by chaining subscripts |

A sub-field that is absent from a row yields `NULL` and is simply not indexed for that row — documents need not share a uniform shape.

The index answers `@@` conditions on these expressions. A comparison such as `=`, `>=` or `BETWEEN` on the same expression returns the same rows, but it checks every row of the index. To find the whole value of a sub-field without a dictionary, write `(doc['sku']::VARCHAR) @@ 'A-100'`, and for a range use [range matching](./full-text-search.md#range-queries), as in `(doc['priority']::INTEGER) @@ ts_ge(3)`.

## Nested fields

Reach into a nested object by chaining subscripts — `doc['attrs']['brand']` — and cast the leaf to its type. Any depth works, and the nested extraction is indexed exactly like a top-level one. Here `attrs.brand` is indexed and searched as analyzed text:

<SqlLogicTest id="search/json/example_006" />

## Array fields

Cast an array sub-field to a typed array (`::VARCHAR[]`) and it is indexed **element by element**: a row matches if **any** element matches. Combine with [`ts_all`](../reference/sql/functions/search/full-text.md#ts_all) to require *every* value, or [`ts_any`](../reference/sql/functions/search/full-text.md#ts_any) for "at least N of". Using the same `catalog_idx` from above:

<SqlLogicTest id="search/json/example_007" />

## Search a product catalog

The next sections search one catalog through four paths. Every row is one product stored whole in a `doc` VARIANT column. The index reaches into that JSON and lifts out the name, brand, tags and price as four paths you can search on their own.

<details>
<summary>Schema and sample data</summary>

<SqlLogicTest id="search/json-examples/setup" />

</details>

### Full-text search a nested field

The product name lives under `doc['name']`. Casting that path to `VARCHAR` and attaching a text dictionary in the index analyzes it for full-text, so `@@ 'laptop'` matches any product whose name contains that word. Notice the query repeats the exact extraction expression you declared in the index.

<SqlLogicTest id="search/json-examples/example_001" />

### Exact match a nested field

A nested path cast to a plain `VARCHAR` with no dictionary is an exact keyword. `doc['attrs']['brand']` matches the stored value verbatim, which means the match is case sensitive: search `Globex`, not `globex`. Attach a text dictionary to that path if you want case folding.

<SqlLogicTest id="search/json-examples/example_002" />

### Match array elements

Cast an array path to `VARCHAR[]` and every element becomes its own indexed term. `@@ 'sale'` matches a row when any element of `doc['tags']` equals that term.

<SqlLogicTest id="search/json-examples/example_003" />

Wrap the terms in `ts_all` to require every one of them. Here a row matches only when its tags contain both `sale` and `new`.

<SqlLogicTest id="search/json-examples/example_004" />

### Range over a nested number

Cast a nested value to `INTEGER` and the path supports range matching. `ts_ge(40)` keeps every product priced at 40 or above and the other comparators work the same way.

<SqlLogicTest id="search/json-examples/example_005" />

### Combine fields in one query

Each indexed path is independent, so you `AND` them together in one `WHERE` clause. This finds laptops priced 50 or above by combining the full-text match on the name with the range on the price, both served from the same index.

<SqlLogicTest id="search/json-examples/example_006" />

## Assigning a tokenizer per sub-field

Each extraction takes its **own** [dictionary](./text-analysis.md) in the opclass position, so different sub-fields can be analyzed differently in the same index — a stemming dictionary on a description, lower-casing on a title, and a verbatim (no-dictionary) identifier — while numeric and temporal sub-fields get range matching automatically. Here `'fails'` finds both `failing` and `failed` in the stemmed descriptions, and the `sku` matches only as a whole value:

<SqlLogicTest id="search/json/example_002" />

## Returning a payload without searching it

To keep a `VARIANT` only for *retrieval*, `INCLUDE` the column so it is returned straight from the index's columnstore alongside a text column you do search — no extraction needed:

<SqlLogicTest id="search/json/example_003" />

## Indexing raw JSON text

When the column must stay `JSON`, index a [JSON extraction expression](../reference/sql/functions/json.md#json-extraction-functions) such as `doc ->> 'host'`, and repeat the same extraction in the query. This works, but every match re-parses the JSON text and pays the [whitespace/round-trip pitfalls](../reference/sql/types/json.md) that `VARIANT` avoids. Without a dictionary, as below, the extracted value is indexed verbatim and matches only as a whole; give the expression a dictionary to search the words in it:

<SqlLogicTest id="search/json/example_004" />

A JSON `null` value is not SQL `NULL`. `doc -> 'k' IS NULL` matches only rows where `k` is missing, because `->` returns the JSON value `null` when `k` holds one; `doc ->> 'k' IS NULL` matches both, because `->>` returns SQL `NULL` for a JSON `null`. A cast of a JSON `null` to a number or a `BOOLEAN` is SQL `NULL` as well: `(doc -> 'k')::INTEGER IS NULL` matches rows where `k` is missing or holds `null`, and `NOT ((doc -> 'k')::INTEGER = 42)` matches neither. An index on the expression answers all of these the same way as the table does.

With a dictionary, an index on a `->` extraction keeps each value as the JSON kind it has: a number, a string, a boolean or `null`, and a string also as the number or the boolean it converts to. It answers a cast of the extraction to `DOUBLE` or `BOOLEAN` directly, by the rules of the cast on the table: `(doc -> 'k')::DOUBLE = 42` matches `42` and `"42"`, `(doc -> 'k')::DOUBLE = 1` matches `1`, `"1"` and `true`, and `(doc -> 'k')::BOOLEAN` is true for `true`, for a string such as `"true"` or `"yes"`, and for every number but `0`. A value the cast fails on, such as `"abc"`, raises no error in the index: `=` and a range do not match it, `<>` and `NOT` do. A `TRY_CAST` compares the same way, except that `<>`, `NOT IN` and `IS NULL` on it are checked on each row, because it is `NULL` where the conversion fails. A comparison of any other cast, such as `::INTEGER`, `::REAL`, `::DATE` or `::VARCHAR`, and of the extraction itself, is checked on each row with the cast's own rules, so it gives the table's answer but does not narrow the search; `@@` still searches the string values through the index. To search such a cast through the index, index the cast expression itself, `((doc -> 'k')::INTEGER)`:

<SqlLogicTest id="search/json/example_008" />

## Indexing every path of a `JSON` column

Give a `JSON` column a dictionary in the index, `USING inverted (doc dict)`, and the index keeps every path inside each document, through nested objects and arrays, without listing the paths in the index. A condition on a chain of `->` with constant keys, such as `doc -> 'user' -> 'plan'`, or on a `#>` path, uses the index for that path the way it uses an indexed `->` extraction: `@@` searches its string values through the dictionary, and a cast to `DOUBLE` or `BOOLEAN` compares its values by the rules of the cast, so `(doc -> 'price')::DOUBLE = 42` matches `42` and `"42"`. The elements of an array are `(doc -> 'tags')::JSON[]`, and a path through arrays is a JSONPath wildcard over the text, such as `json_extract(doc::VARCHAR, '$.items[*].name')`. Either matches a row when any element matches, while `doc -> 'tags'` reaches only the documents where `tags` is not an array.

<SqlLogicTest id="search/json/example_009" />

`@@` on the column itself searches every string of the document, under any key and in any array, and a document that is one string. Keys, numbers and booleans are not searched. Two words may be in different strings, while a phrase is in one string, or runs on from one string of an array to the next as in an array column; it needs a dictionary with positions. `NOT` matches the documents where no string matches, also the ones without any string. For [`BM25`](../reference/sql/functions/search/scoring.md) each path is a text of its own, and a document's score is the sum over its paths. The search looks a word up under every path the index holds: with a few dozen different paths that takes about as long as a search of one path, with ten thousand ten times as long or more.

<SqlLogicTest id="search/json/example_011" />

`IS NULL`, `NOT` and `<>` on a path use the index too. `(doc -> 'tags') IS NULL` matches the documents without `tags`, not the ones where it is `{}`, `[]` or `null`, and `doc ->> 'tags' IS NULL` matches the ones with `null` as well. `NOT ((doc -> 'plan') @@ 'pro')` and `(doc -> 'price')::DOUBLE <> 7` match only documents that have the path, also where it holds a value that is no string or does not convert to a number, except that a `null` matches no comparison with a number. A path through a wildcard is an empty list where a document has nothing at it, so its negation matches those documents, and it is `NULL` only where the document is.

Every other condition on a path gives the table's answer: one on its text, which `->>` returns, and one on any other cast. The condition decides how much of the work the index does:

| Checked | Conditions |
| :--- | :--- |
| In the index alone | With a [`keyword()`](../reference/sql/statements/create-text-search-dictionary/keyword.md) dictionary: `=`, `<>`, `IN` and `NOT IN` with a text that no number, object or array can have, such as `doc ->> 'plan' = 'pro'` |
| On the rows the index finds | `=` and `IN` with any other text, such as `'42'`, or with another dictionary; with a `keyword()` dictionary, a pattern, such as `doc ->> 'plan' LIKE 'pro%'`, `<`, `>` and `BETWEEN` on the text; `=`, `IN`, `<`, `>` and `BETWEEN` on a cast to a number, such as `(doc ->> 'price')::INTEGER < 10`; a cast to `BOOLEAN` |
| On every row | Everything else, such as any other `<>` or `NOT IN`, `IS NULL` on a `TRY_CAST`, a cast to another type, such as `DATE`, a path that indexes into an array, such as `doc -> 'tags' -> 0`, and a `#>` path with a key that reads as a number |

<SqlLogicTest id="search/json/example_010" />

`GROUP BY` on the text of a path counts its values [in the dictionary](../reference/sql/functions/search/term-dictionary.md#implicit-rewrites) when the dictionary is a `keyword()` one, instead of reading every document. The documents without the path and the ones with a `null` make the `NULL` group. A segment where the path also holds a number, an object or an array is read from the documents.

<SqlLogicTest id="search/json/example_012" />

Where some rows hold another kind of value at the path than the condition compares with, such as an object among numbers, the index finds every row that has the path. A pattern or a range of texts is looked up only where that takes less work than checking the rows, so not where it matches most of the texts or where another condition leaves only a few rows; `(doc -> 'plan') @@ ts_starts_with('pro')` always stays in the index. A number outside the range of the cast's type raises an error only when its row is checked.

`@@` takes the path itself and not its text, `(doc -> 's') @@ 'x'` and not `doc ->> 's' @@ 'x'`. `ts_like` and `ts_regexp` on the column or on one of its paths raise an error when its dictionary generates wildcard n-grams: index the path as an expression to use them. Of two equal keys in one object, the index keeps the first, the one `->` returns. A document with a path longer than 4096 bytes, such as one nested more than 2048 arrays deep, raises an error when its row is written or the index is created. [`sdb_index_paths()`](../reference/system-catalogs/sdb-functions.md#sdb_index_paths) lists the paths an index holds.

## Indexing a `JSON` column as `VARIANT`

You do not have to migrate the column to `VARIANT` to get shredded, typed sub-field indexing — **cast to `VARIANT` inside the index expression**. The column stays `JSON` (a JSON-typed column casts straight with `::VARIANT`; a `VARCHAR` holding JSON needs `::JSON::VARIANT` first), while the index extracts typed sub-fields just as a real `VARIANT` column would:

<SqlLogicTest id="search/json/example_005" />

This is the best of both worlds when you cannot change the schema: the stored bytes remain JSON, but each indexed sub-field is shredded and typed. The cast happens once per row at index-build time, not on every search. As always, the query must repeat the exact indexed expression — including the `::VARIANT` cast.

## See also

- [What to Index](./what-to-index.md) — columns, expressions, arrays and sizing
- [Text Analysis](./text-analysis.md) — dictionaries and tokenizers
- [Full-Text Search](./full-text-search.md) · [`VARIANT` type](../reference/sql/types/variant.md) · [JSON type](../reference/sql/types/json.md)
- [Faceted Search](./facets.md): count and drill down over the values you extracted
- [Exact Value Matching](./recipes/matching/exact-values.md): keyword matching in more depth
