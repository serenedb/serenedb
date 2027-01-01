---
title: Elasticsearch bool query in SQL
sidebar_label: Bool query
description: "Run an Elasticsearch bool query on SereneDB: must, filter, must_not, should and minimum_should_match through the _search API, and the same query in SQL."
sidebar_position: 1
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The Elasticsearch [`bool` query](https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-bool-query.html) combines other queries in four groups: `must` and `filter` clauses have to match, `must_not` clauses must not match, and `should` clauses are optional matches counted by `minimum_should_match`. SereneDB runs a `bool` query in two ways. The [Elasticsearch API](../../../integrations/elasticsearch-api.md) accepts the same JSON on `/<index>/_search`, and SQL writes each group as a condition in the `WHERE` clause of a query on an [inverted index](../../../search/index.md).

## The four groups in SQL

Each group of a `bool` query maps onto a condition on the inverted index. In SQL, every condition the index answers adds to the [BM25](../../../search/relevance.md) score unless `::score(NULL)` takes it out, so a `filter` clause is the condition wrapped in `::score(NULL)`.

| `bool` group | Elasticsearch | SQL |
|---|---|---|
| `must` | every clause matches and adds to the score | `AND`, with `@@` for full-text clauses |
| `filter` | every clause matches, without scoring | `AND (condition)::score(NULL)` ([per-node score control](../../../reference/sql/functions/search/scoring.md#score-modifier)) |
| `must_not` | no clause matches | `AND NOT condition`, or [`!!`](../../../reference/sql/functions/search/full-text.md#-a-not) inside one `@@` |
| `should` | at least `minimum_should_match` clauses match | `(a OR b)`, with [`::min_match(K)`](../../../reference/sql/functions/search/full-text.md#min-match) for a count above one |

SereneDB's Elasticsearch API differs from Elasticsearch on `filter`: a full-text clause there adds to `_score` as it does in `must`. In SQL, `::score(NULL)` keeps it out of the score.

On one column, [`ts_compound(must, must_not, should[, min_should_match])`](../../../reference/sql/functions/search/full-text.md#ts_compound) packs the `must`, `must_not` and `should` groups into a single `@@` match.

## Sample data

The examples on this page search six articles. To run the requests, [enable the Elasticsearch API](../../../integrations/elasticsearch-api.md#enabling-the-api) on port 9200, then create the index and load the documents:

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles \
  -H 'Content-Type: application/json' -d '{
  "mappings": {
    "properties": {
      "title":  {"type": "text"},
      "tag":    {"type": "keyword"},
      "views":  {"type": "long"},
      "posted": {"type": "date"}
    }
  }
}'

curl -s -u postgres: -X POST http://127.0.0.1:9200/articles/_bulk \
  -H 'Content-Type: application/x-ndjson' --data-binary @- <<'EOF'
{"index": {"_id": "1"}}
{"title": "Postgres wire protocol explained", "tag": "db", "views": 120, "posted": "2026-09-01T10:00:00Z"}
{"index": {"_id": "2"}}
{"title": "Search with BM25 ranking", "tag": "search", "views": 300, "posted": "2026-09-02T11:00:00Z"}
{"index": {"_id": "3"}}
{"title": "Hybrid search in one SQL query", "tag": "search", "views": 80, "posted": "2026-09-10T09:30:00Z"}
{"index": {"_id": "4"}}
{"title": "Vector search basics", "tag": "vector", "views": 45, "posted": "2026-09-15T08:00:00Z"}
{"index": {"_id": "5"}}
{"title": "Faceted search with SQL", "tag": "search", "views": 210, "posted": "2026-10-01T12:00:00Z"}
{"index": {"_id": "6"}}
{"title": "Full-text search in Postgres", "tag": "db", "views": 150, "posted": "2026-10-05T12:00:00Z"}
EOF
```

The SQL examples use a table with the same rows. Its inverted index covers every column, and the `title` dictionary analyzes text as the Elasticsearch API does, so a query scores the same in both:

<details>
<summary>Schema and sample data for SQL</summary>

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/setup" />

</details>

## must, filter and must_not

A `bool` query with `must`, `filter` and `must_not` returns the documents that match every `must` and `filter` clause and no `must_not` clause. This request finds the articles whose title has `search`, tagged `search`, without `hybrid` in the title. The same body runs on Elasticsearch and on SereneDB's `_search`:

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "query": {
    "bool": {
      "must":     [{"match": {"title": "search"}}],
      "filter":   [{"term": {"tag": "search"}}],
      "must_not": [{"match": {"title": "hybrid"}}]
    }
  },
  "_source": false
}'
```

```json
{...,"hits":{"total":{"value":2,"relation":"eq"},"max_score":0.11318076,"hits":[{"_index":"articles","_id":"2","_score":0.11318076},{"_index":"articles","_id":"5","_score":0.11318076}]}}
```

In SQL, `must` is the `@@` match, `filter` is the tag condition under `::score(NULL)` and `must_not` is `NOT`. `NOT` leaves out the rows whose column is NULL, which `must_not` keeps: `(NOT title @@ 'hybrid' OR title IS NULL)` keeps them too. The scores are the `_score` values of the response above, rounded:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/must_filter_must_not" />

Without `::score(NULL)`, the tag condition counts as a `must` clause: it adds to the score, and the ranking changes. Here article 3 also comes back, since this query has no `NOT`:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/filter_scores" />

The `must` and `must_not` clauses on `title` also fit into one `ts_compound` match, with `NULL` for the empty `should` group:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/ts_compound" />

## should and minimum_should_match

A `should` clause is optional: `minimum_should_match` sets how many of them a document has to match. This request keeps the articles posted in September 2026 and requires one of two title words:

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "query": {
    "bool": {
      "filter": [{"range": {"posted": {"gte": "2026-09-01", "lt": "2026-10-01"}}}],
      "should": [{"match": {"title": "sql"}}, {"match": {"title": "bm25"}}],
      "minimum_should_match": 1
    }
  },
  "_source": false
}'
```

```json
{...,"hits":{"total":{"value":2,"relation":"eq"},"max_score":0.72295254,"hits":[{"_index":"articles","_id":"2","_score":0.72295254},{"_index":"articles","_id":"3","_score":0.4043823}]}}
```

In SQL, the `should` group is an `OR`, and the date range is a `filter` under `::score(NULL)`:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/should" />

On the Elasticsearch API, `should` clauses follow these rules:

- Without `must` or `filter`, at least one `should` clause has to match, even when `minimum_should_match` is `0`.
- With `must` or `filter`, `should` clauses are ignored unless `minimum_should_match` is `1`.
- `minimum_should_match` takes the integers `0` and `1`.
- A `should` group holds either full-text clauses or other clauses, not both, unless it is ignored.

A `bool` query with only `should` clauses, such as `tag` is `vector` or `views` is at least 200, is a plain `OR` in SQL:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/should_only" />

## Nested bool queries

A clause of a `bool` query can be another `bool` query. This request requires a `db` or `vector` tag in a nested `should` and excludes articles with fewer than 100 views:

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "query": {
    "bool": {
      "must": [{"bool": {"should": [{"term": {"tag": "db"}}, {"term": {"tag": "vector"}}]}}],
      "must_not": [{"range": {"views": {"lt": 100}}}]
    }
  },
  "_source": false
}'
```

```json
{...,"hits":{"total":{"value":2,"relation":"eq"},"max_score":1.0,"hits":[{"_index":"articles","_id":"1","_score":1.0},{"_index":"articles","_id":"6","_score":1.0}]}}
```

In SQL, a nested `bool` query is a parenthesized condition:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/nested" />

## Options that need SQL

The Elasticsearch API answers `400` to the `bool` options below. SQL expresses each of them:

| `bool` option | SQL |
|---|---|
| `minimum_should_match` above `1` | `(a OR b OR c)::min_match(K)` |
| `minimum_should_match` as a percentage | an integer count in `::min_match(K)` |
| a `should` group that has to match and mixes full-text and other clauses | an `OR` of `@@` matches and other conditions |
| `boost` | [`^`](../../../reference/sql/functions/search/full-text.md#a--factor-boost) or `::boost(factor)` on a clause |

At least two of three conditions, across the `title` and `views` columns:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/min_match" />

A full-text match or a `db` tag. The tag branch is under `::score(NULL)`, so the articles it adds score `0`:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/mixed_should" />

`sql` weighed twice as much as `search`:

<SqlLogicTest id="get-started/migration/elasticsearch/bool-query/boost" />

## Querying an index the API created

An index the Elasticsearch API created is the table `es.<index>`, and its `text` fields are in the inverted index `es."<index>$text"` ([Indices in SQL](../../../integrations/elasticsearch-api.md#indices-in-sql)). The first query of this page runs against it directly and returns the `_score` values of the `_search` response:

```sql
SELECT
    _id,
    title,
    BM25(t.tableoid) AS score
FROM es."articles$text" AS t
WHERE title @@ 'search'
  AND tag = 'search'
  AND NOT title @@ 'hybrid'
ORDER BY score DESC, _id;
```

```text
 _id |          title           |   score
-----+--------------------------+------------
 2   | Search with BM25 ranking | 0.11318076
 5   | Faceted search with SQL  | 0.11318076
```

That index covers only the `text` fields, so the `tag` condition is checked on the table and adds nothing to the score.

## See also

- [Migrating from Elasticsearch](./index.md): the other Elasticsearch queries, analyzers and aggregations in SQL
- [Elasticsearch API](../../../integrations/elasticsearch-api.md#bool-queries): the `bool` options `_search` accepts
- [Full-text search functions](../../../reference/sql/functions/search/full-text.md#ts_compound): `ts_compound`, `||`, `&&`, `!!` and `::min_match`
- [Relevance scoring](../../../reference/sql/functions/search/scoring.md#per-node): `::score` and `::merge`
