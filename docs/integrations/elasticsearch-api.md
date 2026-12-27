---
redirect_from:
    - /docs/clients/elasticsearch-api
title: Elasticsearch API
description: "Enable a subset of the Elasticsearch REST API on SereneDB, so Elasticsearch clients can create indices, bulk-load documents and search with the Query DSL."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

# Elasticsearch API

A SereneDB server can answer a subset of the Elasticsearch REST API over HTTP. Code and tools written for Elasticsearch, such as the official client libraries, ingestion jobs that post to `_bulk` and `curl` scripts, can create indices, write documents and search them without changes, as long as they stay inside the subset this page describes.

Every index is an ordinary table, so the same documents are queryable with SQL, and SQL remains the full interface to them. Use this API to keep existing Elasticsearch code working and SQL for everything it does not cover. To port the queries themselves, see [Migrating from Elasticsearch](../get-started/migration/elasticsearch/index.md).

## Enabling the API

Add an HTTP listener with `?api=es`:

```bash
serened ./data --listen 'postgres://127.0.0.1:7890,http://127.0.0.1:9200?api=es'
```

`--listen` takes every endpoint in one comma-separated value, so keep the PostgreSQL endpoint in the same list. An `http://` or `https://` endpoint without a port listens on 80 or 443, while a `postgres://` endpoint needs an explicit port. A path after the port, as in `postgres://127.0.0.1:7890/postgres`, is ignored, and a `\` in an `http://` or `https://` endpoint stops the server at startup.

Indices live in the listener's database, which is `postgres` unless `db=` names another one, as in `?api=es&db=shop`. That database must exist, or the server does not start and logs `database 'shop' does not exist`.

The Elasticsearch API needs a listener of its own: its index routes (`PUT /<index>`, `GET /<index>` and the rest) take every path at the root, so another API on the same port would hide some index names. A listener that names `es` with another API stops the server at startup with `needs a listener of its own`. Serve the other HTTP APIs on another endpoint, for example the [MCP endpoint](../reference/sql/functions/docs.md#documentation-for-ai-agents-over-mcp):

```bash
serened ./data --listen 'postgres://127.0.0.1:7890,http://127.0.0.1:9200?api=es,http://127.0.0.1:8080?api=mcp&api=otel'
```

A listener serves several APIs when the `api` key repeats, as in `?api=mcp&api=otel`. Do not join the values with a comma. The comma separates endpoints in `--listen`, so `?api=mcp,otel` stops the server at startup with `invalid network endpoint 'otel'`.

Browser-based tools need CORS. `--http_cors_origins` takes a comma-separated list of allowed origins or `*`, and the server answers preflight `OPTIONS` requests. For a listed origin, the server echoes the request's `Origin` and allows credentials. With `*`, it answers `Access-Control-Allow-Origin: *` without allowing credentials, so a browser tool that sends credentials must be listed by its origin.

A client that closes its connection before the answer arrives cancels the statement its request runs.

Check that the listener answers:

```bash
curl -s -u postgres: http://127.0.0.1:9200/
```

```json
{"name":"serenedb","cluster_name":"serenedb","version":{"number":"9.6.0","build_flavor":"default"},"tagline":"You Know, for Search"}
```

The listener targets the Elasticsearch 9.6.0 REST API for the operations on this page. Responses carry the `X-Elastic-Product: Elasticsearch` header that the official clients check before they accept a server.

## Authentication

By default, every request needs credentials, including local requests. A request without them or with invalid credentials gets `401` with a `WWW-Authenticate: Basic` challenge, and a `Bearer` one too where an `oauth` or `jwt` rule applies.

The `Authorization` header carries a catalog role and its [password](../operate/security/client-authentication.md#passwords), the same credentials `psql` uses, as base64 of `<role>:<password>` after any of these schemes, or a token alone after `Bearer`:

| Scheme | Header |
|---|---|
| `Basic` | `Authorization: Basic <base64 of role:password>` |
| `ApiKey` | `Authorization: ApiKey <base64 of role:password>` |
| `Bearer` | `Authorization: Bearer <base64 of role:password>` |
| `Bearer` | `Authorization: Bearer <JWT>`, under an [`oauth` or `jwt` rule](../operate/security/client-authentication.md#logins-to-the-http-apis), which maps the token to its role |

Over `https://`, a client certificate a `cert` rule accepts logs in without the header, as the role it maps to. A listener started with `anonymous_role=<role>` lets a request without credentials in as that role, when a rule (`trust`) admits it.

`GET /_security/_authenticate` returns the role a request runs as, with the method that admitted it as the realm (`native` for passwords and `trust`, `ldap`, `pki` for certificates, `jwt` for tokens). A request with the header `es-security-runas-user: <role>` runs as that role, as after `SET ROLE`: the login must be a member of it, otherwise the request gets `403`.

A login follows the server's [client authentication rules](../operate/security/client-authentication.md#logins-to-the-http-apis), as a `psql` login does, whatever the scheme: with the default rules `postgres` is trusted from a loopback address, which is why the examples on this page use `-u postgres:`, and every other role needs its password. A role that does not exist or has no `LOGIN`, a role whose `VALID UNTIL` has passed, a wrong password and a login a rule rejects get `401`.

`ApiKey` and `Bearer` serve clients that send only those schemes:

```bash
curl -s -H "Authorization: ApiKey $(printf 'postgres:' | base64)" http://127.0.0.1:9200/_cat/indices
```

### A feeder on a private network

Some clients omit credentials on `HEAD` and `PUT` but send their hostname as the Basic username on writes. Give the feeder its own login matching that username. For a fresh database and a client named `feeder`, run the following as an administrator.

```sql
CREATE ROLE feeder LOGIN;
CREATE SCHEMA es;
GRANT USAGE, CREATE ON SCHEMA es TO feeder;
```

Add a rule before the password rules for the feeder's address, replacing `192.0.2.10` with the source address the server sees. A `trust` rule accepts any password for that role. The same rule applies to PostgreSQL connections, so restrict network access to both ports.

```text
host postgres feeder 192.0.2.10/32 trust
```

On the private HTTP listener, use `?api=es&anonymous_role=feeder`. Clients without credentials now use the same role as `Basic` requests from `feeder`. A different username must pass its own authentication rules. Check the effective role with `GET /_security/_authenticate`.

In Docker, leave `SERENEDB_HOST_AUTH_METHOD` unset and supply a rules file with `--hba_config`. Setting the variable to `trust` lets every reachable client use any login role and still leaves requests without a username unauthenticated unless the listener has an `anonymous_role`. Keep the listener off public networks. Anyone admitted as `feeder` can read, change and delete its indices.

## Privileges

An index is a table in the `es` schema (see [Indices in SQL](#indices-in-sql)), so a request needs the [privileges](../operate/security/privileges.md) its role would need in SQL:

| Request | Privilege |
|---|---|
| `PUT /<index>`, or the first write to a missing index | `CREATE` on the `es` schema, or on the database while `es` does not exist |
| `PUT /<index>/_mapping`, `PUT /<index>/_settings`, or a write that adds a field to the mapping | ownership of the index's table |
| creating documents | `INSERT` on the index's table |
| replacing documents | `INSERT`, `UPDATE` and `SELECT` on the index's table |
| partial updates and upserts | `SELECT` on `_id` and `_source` to read a document, plus replacement privileges to write it |
| deleting documents | `DELETE` and `SELECT` on the index's table |
| `POST /<index>/_update_by_query` | `UPDATE` and `SELECT` on the index's table |
| `POST /_reindex` | `SELECT` on the source tables, plus the privileges to create or replace documents in the destination. With `"op_type": "create"`, `INSERT` and `SELECT` on it |
| reading documents, searching | `SELECT` on the index's table |
| `GET /<index>`, `HEAD /<index>`, `GET /<index>/_mapping`, `GET /<index>/_settings` | any privilege on the index's table |
| `POST /<index>/_refresh` | `MAINTAIN` on the index's table |
| `DELETE /<index>` | ownership of the index's table |
| adding, changing or removing an alias | ownership of the index's table, plus `CREATE` on the `es` schema for a new alias or ownership of an existing one |

Every request on an existing index also needs `USAGE` on the `es` schema. A request through an [alias](#aliases) needs the same privileges on the tables behind it and none on the alias. A pattern such as `logs-*` or `_all` covers only the indices the role can read, while a list or an alias with an index it cannot read fails. The role that creates an index owns its table, and the `es` schema when the request creates it; the role's `ALTER DEFAULT PRIVILEGES` apply to both, as they do to `CREATE TABLE` and `CREATE SCHEMA`.

## Indices and mappings

`PUT /<index>` creates an index from the `properties` of its `mappings`:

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
```

```json
{"acknowledged":true,"shards_acknowledged":true,"index":"articles"}
```

### Field types

| Mapping type | SQL column type | Notes |
|---|---|---|
| `text` | `text` | analyzed for full-text search, see [Text analysis](#text-analysis) |
| `match_only_text` | `text` | like `text`, but every word that matches scores `1.0`; no sorts and aggregations |
| `keyword` | `text` | matched as an exact value |
| `wildcard` | `text` | like `keyword`, but every match scores `1.0` |
| `constant_keyword` | `text` | one [value](#constant-values) for the whole index |
| `long` | `bigint` | |
| `integer` | `integer` | |
| `short` | `smallint` | |
| `byte` | `tinyint` | |
| `unsigned_long` | `ubigint` | 0 to 18446744073709551615 |
| `double` | `double precision` | |
| `float` | `real` | |
| `half_float` | `real` | rounded to the nearest 16-bit float |
| `scaled_float` | `double precision` | rounded to a multiple of 1 / `scaling_factor` |
| `boolean` | `boolean` | |
| `date` | `timestamp without time zone` | stored in UTC |
| `date_nanos` | `timestamp_ns` | stored in UTC with nanoseconds, from 1970 to 2262-04-11T23:47:16.854775806Z |
| `ip` | `inet` | IPv4 and IPv6 addresses; `::ffff:1.2.3.4` is `1.2.3.4` |
| `geo_point` | `struct(lat double precision, lon double precision)` | rounded like in Elasticsearch, by less than 1 cm |
| `binary` | `text` | Base64, returned and not searched |
| `dense_vector` | `real[dims]` | for the [kNN search](#knn-search), see [Vectors](#vectors) |

- Any other type fails with `400 mapper_parsing_exception` and `No handler for type [...]`. That includes `nested`.
- An `object` can only be declared with `"enabled": false`, see [Objects and arrays](#objects-and-arrays). A field with `properties` of its own is rejected.
- A field name cannot contain `.` and cannot be the name of a metadata field, such as `_id` or `_index`.
- A `text`, `match_only_text`, `keyword` or `wildcard` field can have subfields of the types `keyword`, `text` and `wildcard`, see [Subfields](#subfields). A subfield of another type and one under a field of another type fail with `400 mapper_parsing_exception`.
- A number too large for the `scaling_factor` of its `scaled_float` field, more than 9223372036854775807 after the multiplication, fails the document.
- A `binary` field cannot be searched, sorted or aggregated, and `exists` does not find it. `"doc_values": true` on it fails with `400 mapper_parsing_exception`.
- `null_value` works on `keyword`, `long`, `integer`, `double`, `float`, `boolean` and `date` fields, and `copy_to` on all but `dense_vector` fields. On the others they fail with `400 mapper_parsing_exception`.
- `-0.0` equals `0.0` in queries, sorts and aggregations.
- `ignore_above` on a `keyword` or `wildcard` field makes longer values count as missing in queries, sorts and aggregations.
- `numeric_detection` and `dynamic_date_formats` fail with `400 mapper_parsing_exception`, unless they ask for the default behavior.
- Parameters that would change an answer fail with `400 mapper_parsing_exception`: `fielddata: true`, `fielddata_frequency_filter`, `script`, `split_queries_on_whitespace: true`, `time_series_dimension: true`, a `locale` other than `en`, an analyzer that is not [supported](#text-analysis), and `null_value` on a subfield. So does a parameter Elasticsearch doesn't have for the type.
- `index_phrases`, `index_prefixes`, `term_vector`, `eager_global_ordinals`, `position_increment_gap`, `synthetic_source_keep` and `time_series_metric: gauge` are kept and returned, and have no effect.
- `_routing` with `required`, `_source` with `enabled: false`, `includes` or `excludes`, and `runtime` fields fail with `400 mapper_parsing_exception`. `_meta` is kept and returned.
- `settings` are described in [Settings](#settings).
- A field that appears twice in a document fails the document with `400 document_parsing_exception`. Inside objects, in fields that are not mapped, and where the first value is `null`, the second one is not noticed.
- A `PUT` without a body creates an index with no fields.
- An index name uses lowercase letters, digits, `-`, `_`, `+` and `.`, is at most 255 characters long and cannot start with `-`, `_` or `+`.

### Indexed fields

Every field is in the [inverted index](../search/index.md) of its index, so a query on it reads only the documents that match: `text` by the terms of its analyzer, and the values of the other types as a whole. `"index": false` leaves a field out:

```json
{"mappings": {"properties": {"tag": {"type": "keyword"}, "trace": {"type": "keyword", "index": false}}}}
```

- Writes are faster and the index is smaller without the field. Queries, sorts and aggregations on it still work and give the same documents, but a query reads the whole column. In a ranked query, every match of a `keyword` or `boolean` field without the index scores `1.0`, as in Elasticsearch.
- A `text` field with `"index": false`, or another field with both `"index": false` and `"doc_values": false`, cannot be searched. A query on it fails with `400`, `exists` finds nothing, and a query string without `fields` skips it.
- `doc_values` is kept and returned. Every field has a column to sort and aggregate by, also with `"doc_values": false`.
- `index` and `doc_values` cannot change for a field that exists.
- `norms: false` on a `text` field leaves out the length of its values, so it doesn't count in the score. It cannot change for a field that exists; Elasticsearch lets you turn norms off later.
- `index_options` on a `text` field sets what the index keeps of a word: `positions`, the default, `freqs` (no phrases), `offsets`, or `docs`, which needs `"norms": false`. It cannot change for a field that exists.

### Vectors

A `dense_vector` field has an [HNSW index](../search/vector-tuning.md) over vectors of `dims` numbers, from 1 to 4096:

```json
{"mappings": {"properties": {"embedding": {"type": "dense_vector", "dims": 384, "similarity": "cosine"}}}}
```

- `dims` is required. `element_type` is always `float`.
- `similarity` is `cosine` by default, `l2_norm`, `dot_product` or `max_inner_product`.
- `index_options` has the `type`, and `m` and `ef_construction` for the ones with a graph: `hnsw` keeps full vectors in the index, and `int8_hnsw`, `int4_hnsw` and `bbq_hnsw` smaller ones. `flat`, `int8_flat` and `int4_flat` have no graph, and a search compares every vector exactly. Other types and options fail with `400 mapper_parsing_exception`.
- As in Elasticsearch, `int8_hnsw` is the default, and `bbq_hnsw` from 384 dimensions.
- `"index": false` keeps the vectors without a kNN search.
- A vector is an array of numbers, or a Base64 string of its 32-bit big-endian floats. A vector of zeros fails for `cosine`, and one whose length isn't 1 for `dot_product`.
- As in Elasticsearch, `_source` leaves the vectors out unless the request [asks for them](#choosing-fields). They return as arrays of 32-bit floats.
- The only other query on the field is `exists`. Sorts and aggregations on it fail with `400`.

### Constant values

A `constant_keyword` field has the same value in every document of the index, also in those that don't name it. The `value` comes from the mapping, or else from the first document that has one:

```json
{"mappings": {"properties": {"env": {"type": "constant_keyword", "value": "prod"}}}}
```

- A document with another value, `null` or an array in the field fails with `400 document_parsing_exception`.
- The value cannot change. Until there is one, the field is missing in every document.
- An empty `value` fails with `400 mapper_parsing_exception`.

### Field aliases

A field of the type `alias` is another name for the field in its `path`. Queries, sorts, aggregations, `fields` and `docvalue_fields` can use either name:

```json
{"mappings": {"properties": {"took": {"type": "long"}, "duration": {"type": "alias", "path": "took"}}}}
```

- The `path` names a field or a subfield of the same index, never another alias. `PUT /<index>/_mapping` can change it.
- A document cannot have a value for an alias, not even `null`: it fails with `400 document_parsing_exception`. `_source` has the names that were written.
- A dynamic template cannot make an alias.

### Similarity

`similarity` on a `text` or `keyword` field sets how its matches are scored. It is `BM25`, the default, `boolean`, or a name that the settings of the index define:

```json
{
  "settings": {"similarity": {"short": {"type": "BM25", "k1": 1.5, "b": 0.2}}},
  "mappings": {"properties": {"title": {"type": "text", "similarity": "short"}}}
}
```

| `type` | Parameters (defaults) |
|---|---|
| `BM25` | `k1` (1.2), `b` (0.75), `discount_overlaps` (no effect) |
| `boolean` | |
| `LMDirichlet` | `mu` (2000) |
| `LMJelinekMercer` | `lambda` (0.1) |
| `DFI` | `independence_measure`: `standardized`, `saturated` or `chisquared` |

- The [scorers of SereneDB](../search/relevance.md#other-scorers) are types too, with the names and parameters they have in SQL, such as `{"type": "tfidf", "with_norms": true}`. Elasticsearch refuses these.
- `DFR`, `IB` and `scripted` fail with `400 illegal_argument_exception`.
- A similarity named `default` applies to every `text`, `keyword` and `boolean` field that doesn't name one.
- Similarities are defined when the index is created. The similarity of a field cannot change.

### Normalizers

A `normalizer` changes the values of a `keyword` field before they are indexed, sorted and aggregated, and the values that a query compares with them. `lowercase` is built in, and the settings can define others from the filters `lowercase` and `asciifolding`:

```json
{
  "settings": {"analysis": {"normalizer": {"plain": {"type": "custom", "filter": ["lowercase", "asciifolding"]}}}},
  "mappings": {"properties": {"tag": {"type": "keyword", "normalizer": "plain"}}}
}
```

- `ignore_above` counts the characters of the value as it was given.
- The normalizer of a field cannot change. A field whose normalizer has other filters fails with `400 mapper_parsing_exception`.

### Values that need care

| Parameter | For | Effect on a write |
|---|---|---|
| `null_value` | every type but `text` | an explicit `null` is indexed as this value, a missing field is not |
| `copy_to` | every type | the value is also indexed in these fields, one name or a list |
| `ignore_malformed` | numbers, `boolean`, `date` | a value that doesn't fit is skipped, and the document is kept |
| `coerce` | numbers | with `false`, a string and a fraction for a whole number don't fit the field |

```json
{
  "settings": {"index.mapping.ignore_malformed": true},
  "mappings": {"properties": {
    "sku": {"type": "keyword", "copy_to": "code", "null_value": "none"},
    "code": {"type": "keyword"},
    "price": {"type": "double", "coerce": false}
  }}
}
```

- `_source` always keeps the document as it was sent.
- The names of the skipped fields are in the column `_ignored` of the index's table.
- The settings `index.mapping.ignore_malformed` and `index.mapping.coerce` apply to every field that doesn't set the parameter itself.
- An array never fits a field, also with `ignore_malformed`. See [Objects and arrays](#objects-and-arrays).
- The target of a `copy_to` can get one value per document. A document that gives it more, from several fields or its own, fails with `400 document_parsing_exception`.
- A target without a mapping is added like any [new field](#dynamic-mapping).
- `null_value` cannot change for a field that exists. The others can, and apply to later writes.

### Dynamic mapping

An index does not have to be declared. The first write creates a missing index, and the first value of a new field that is not `null` adds the field to the mapping:

| First value | Mapping |
|---|---|
| an integer | `long` |
| a number with a fraction or an exponent | `float` |
| `true` or `false` | `boolean` |
| an ISO 8601 date with at least a year and a month, such as `2026-09`, `2026-09-01` or `2026-09-01T10:00:00Z` | `date` |
| `2026/09/01` or `2026/09/01 10:00:00` | `date` with the `format` `yyyy/MM/dd HH:mm:ss\|\|yyyy/MM/dd\|\|epoch_millis` |
| any other string | `text` with a `keyword` subfield whose `ignore_above` is 256 |

- `null`, `[]` and arrays of `null` add nothing.
- An object or an array of values is kept in `_source` alone, see [Objects and arrays](#objects-and-arrays).
- The type never changes once the field exists. Later values have to fit it, or the document fails. A `date` field accepts only values in its [`format`](#date-formats).
- A document that fails adds no fields.
- `index` and `create` create a missing index, and so does an update, with or without an upsert. A `delete` does not.
- An index has at most 1000 fields. A `keyword` subfield counts as one.

`dynamic` in `mappings` sets what happens to fields that are not in the mapping:

| `dynamic` | A new field |
|---|---|
| `true`, the default | is added to the mapping |
| `false` | is kept in `_source` and returned with the document, but queries, sorts and aggregations cannot use it |
| `"strict"` | fails the document with `400 strict_dynamic_mapping_exception` |

`"date_detection": false` in `mappings` maps every new string as text. `dynamic_templates` picks the mapping of new fields by their name and value. The first template that matches wins:

```json
{
  "date_detection": false,
  "dynamic_templates": [
    {"message": {"match": "message", "mapping": {"type": "text"}}},
    {"strings": {"match_mapping_type": "string", "mapping": {"type": "keyword", "ignore_above": 1024}}}
  ]
}
```

- The conditions are `match`, `unmatch`, `path_match`, `path_unmatch`, `match_mapping_type` and `unmatch_mapping_type`, with one value or a list. `*` in a name stands for any characters.
- `{name}` and `{dynamic_type}` in the `mapping` stand for the name of the field and the type it would get.
- A template cannot map objects, arrays and the fields in them.
- `"match_pattern": "regex"`, `runtime`, and a `mapping` that no value could use fail with `400 mapper_parsing_exception`.
- `PUT /<index>/_mapping` with `dynamic_templates` replaces all templates. Fields that exist keep their mapping.

### Date formats

`format` on a `date` or `date_nanos` field says what its values look like. Separate several formats with `||`; they are tried in order. The default is `strict_date_optional_time||epoch_millis`, for `date_nanos` `strict_date_optional_time_nanos||epoch_millis`. A value in another format fails the document.

- `strict_date_optional_time` and `iso8601` are ISO 8601 with at least a year: `2026`, `2026-09-01`, `2026-09-01T10:00:00.123+02:00`. The date and the time are separated by a `T`.
- `epoch_millis` and `epoch_second` are numbers, as JSON numbers or as strings.
- These names work with and without `strict_` in front: `date`, `date_hour`, `date_hour_minute`, `date_hour_minute_second`, `date_hour_minute_second_fraction`, `date_hour_minute_second_millis`, `date_time`, `date_time_no_millis`, `hour`, `hour_minute`, `hour_minute_second`, `hour_minute_second_millis`, `year`, `year_month`, `year_month_day`. So do `date_optional_time`, `strict_date_optional_time_nanos`, `basic_date`, `basic_date_time` and `basic_date_time_no_millis`.
- A pattern such as `dd/MMM/yyyy:HH:mm:ss Z` can use `yyyy`, `yy`, `y`, `uuuu`, `MMM` for English month names, `MM`, `M`, `dd`, `d`, `HH`, `H`, `mm`, `m`, `ss`, `s`, `S` to `SSSSSSSSS`, `X` to `XXX`, `x` to `xxx`, `Z`, text in single quotes and optional parts in `[` and `]`.
- Any other format, such as `week_date`, fails with `400 mapper_parsing_exception`.

`format` in a `range` query applies to its bounds, and in a `sort` to the `sort` values of the hits.

### Objects and arrays

Objects and arrays cannot be searched yet. A document that has one in a new field is stored completely, the document's other new fields are mapped, and the field appears in the mapping as an object that is not enabled:

```json
{"properties":{"address":{"type":"object","enabled":false}}}
```

- A field name with a dot, such as `address.city`, is treated the same way: it makes `address` an object.
- From then on the field accepts any value, and it is returned with the document. A query, a sort or an aggregation that names it, or a field inside it, fails with `400 illegal_argument_exception`.
- The field cannot be mapped to another type later, because the documents that are already stored would be missing from its results.
- A field that is already mapped to another type accepts no object and no array: the document fails with `400 document_parsing_exception`.

### Subfields

A subfield reads the same value under another name. Dynamic mapping adds one named `keyword` to each `text` field, and a mapping can declare any number of them under `fields`:

```json
{"mappings": {"properties": {"title": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 256}}}}}}
```

Use `match` on `title` to search for words, and `term`, `range`, `sort` or an aggregation on `title.raw` to work with the whole value. `ignore_above` is a number of UTF-16 units: a longer value counts as missing in that subfield. A subfield is in the inverted index like a field of its own; `"index": false` leaves it out. One that is added to a field later, or gets another `ignore_above`, covers the documents that exist already, and its queries read the column instead of the index.

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"author.keyword": "Jane Doe"}}}'
```

A `text` subfield splits the value with its own `analyzer`, and has its own `norms`, `index_options`, `similarity` and `search_analyzer`:

```json
{"mappings": {"properties": {"tag": {"type": "keyword", "fields": {"words": {"type": "text", "analyzer": "whitespace"}}}}}}
```

One that is added to a field later finds only the documents written after that, as in Elasticsearch. [`_update_by_query`](#updating-by-query) writes the others again.

### Changing a mapping

`PUT /<index>/_mapping` adds fields to an existing index, and can change `dynamic`, add subfields, change `ignore_above`, `copy_to`, `ignore_malformed` and `coerce`, set the `value` of a `constant_keyword` that has none and change the `path` of a field alias:

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles/_mapping \
  -H 'Content-Type: application/json' \
  -d '{"dynamic": "strict", "properties": {"language": {"type": "keyword"}}}'
```

```json
{"acknowledged":true}
```

A field that exists keeps its type: another one fails with `400 illegal_argument_exception` and changes nothing. Documents written before a field was added have no value for it until they are written again, which [`_update_by_query`](#updating-by-query) does.

### Settings

An index keeps the `settings` it was created with, and `GET /<index>/_settings` returns them. `PUT /<index>/_settings` changes the ones that Elasticsearch can change on an open index. `null` removes a setting:

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles/_settings \
  -H 'Content-Type: application/json' -d '{"index": {"max_result_window": 50000}}'
```

```json
{"acknowledged":true}
```

| Setting | Effect |
|---|---|
| `max_result_window` | the most that `from + size` of a search, or the `size` of a scroll, can be, `10000` by default |
| `mapping.coerce`, `mapping.ignore_malformed` | see [Values that need care](#values-that-need-care) |
| `analysis.*` | see [Text analysis](#text-analysis) and [Normalizers](#normalizers) |
| `similarity.*` | see [Similarity](#similarity) |
| `refresh_interval` | none: every search sees the documents written before it, also with `-1` |
| `number_of_shards`, `number_of_replicas`, `codec`, `sort.*`, `mapping.total_fields.limit` | none |

- The other settings of Elasticsearch are kept and have no effect. One that would change what is stored, found or allowed, such as `blocks.write`, fails with `400 illegal_argument_exception`, and so do an unknown setting and a malformed value.
- `preserve_existing=true` sets only what the index doesn't have yet.

### Text analysis

A `text` field is split into words and lowercased, with no stemming and no stop words, as by Elasticsearch's `standard` analyzer. So `café` finds `Café`, while `cafe` does not, and `run` does not find `running`.

`analyzer` in the mapping of a field picks another analyzer:

| Analyzer | Terms of `Wi-Fi, L'Été` |
|---|---|
| `standard` | `wi`, `fi`, `l'été` |
| `simple` | `wi`, `fi`, `l`, `été` |
| `whitespace` | `Wi-Fi,`, `L'Été` |
| `keyword` | `Wi-Fi, L'Été` |

Your own analyzer combines a tokenizer (`standard`, `letter`, `lowercase`, `whitespace` or `keyword`) with the filters `lowercase` and `asciifolding`. This one ignores accents, so `cafe` finds `Café`:

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/places \
  -H 'Content-Type: application/json' -d '{
  "settings": {"analysis": {"analyzer": {
    "folding": {"tokenizer": "standard", "filter": ["lowercase", "asciifolding"]}
  }}},
  "mappings": {"properties": {"name": {"type": "text", "analyzer": "folding"}}}
}'
```

- An analyzer named `default` in the settings applies to every `text` field of the index that doesn't name one, including fields added later.
- Analyzers are defined when the index is created. The analyzer of a field cannot change.
- `search_analyzer` is the analyzer of the queries on the field, and `search_quote_analyzer` that of its phrase queries. They can change. An analyzer named `default_search` in the settings is the one of every `text` field that names neither an `analyzer` nor a `search_analyzer`.
- Other analyzers, tokenizers, filters and options, such as `english` or `stop`, are not supported. An index can define them, but a field that uses one fails with `400 mapper_parsing_exception`.
- Emoji and scripts written without spaces, such as Thai, are split differently than in Elasticsearch, and a word longer than 255 characters stays in one piece.

### Index endpoints

| Request | Answer |
|---|---|
| `GET /<index>` | the aliases, the mapping and the settings |
| `GET /<index>/_mapping` | the mapping, with properties in alphabetical order |
| `PUT /<index>/_mapping` | adds fields to the mapping |
| `GET /<index>/_settings` | the [settings](#settings); `/_settings/<names>` picks some, with patterns |
| `PUT /<index>/_settings` | changes settings |
| `HEAD /<index>` | `200` if the index exists, `404` if not |
| `DELETE /<index>` | drops the index with all its documents |
| `GET /_cat/indices` | one line per index (JSON with `?format=json`); `v` adds the column names and `h=index,docs.count` picks columns |

`GET /<index>`, `HEAD /<index>`, `GET /<index>/_mapping`, `GET /<index>/_settings` and `POST /<index>/_refresh` also take [several indices](#searching-several-indices) and aliases. `PUT /<index>/_mapping` and `PUT /<index>/_settings` take them too and change every index or, after an error, none; with `write_index_only=true` a mapping changes only in the index that writes through the alias go to. `PUT /<index>` and `DELETE /<index>` take the name of one index.

## Aliases

An alias is a second name for one or more indices. Readers and writers that use the alias move to a rebuilt index in one step:

```bash
curl -s -u postgres: -X POST http://127.0.0.1:9200/_aliases \
  -H 'Content-Type: application/json' -d '{
  "actions": [
    {"remove": {"index": "articles-1", "alias": "articles"}},
    {"add":    {"index": "articles-2", "alias": "articles"}}
  ]
}'
```

```json
{"acknowledged":true,"errors":false}
```

| Request | Answer |
|---|---|
| `PUT /<index>/_alias/<alias>` | adds the alias to the index, or replaces its `is_write_index` and `filter`. `POST` works too |
| `DELETE /<index>/_alias/<alias>` | removes the alias from the index |
| `POST /_aliases` | applies the `add`, `remove` and `remove_index` actions together: all of them or, after an error, none |
| `GET /_alias`, `GET /_alias/<alias>`, `GET /<index>/_alias`, `GET /<index>/_alias/<alias>` | the aliases of each index; `HEAD` answers `200` or `404` |

`PUT /<index>` accepts `aliases` next to `mappings`, as in `"aliases": {"articles": {"is_write_index": true}}`.

- Searches, counts, writes, bulk requests and single-document requests take an alias where they take an index. Answers name the index behind the alias in `_index`.
- A switch takes effect for every request that starts after it, on open connections too.
- A write needs one index to go to: the only index of the alias, unless that index has `"is_write_index": false`, or the one with `"is_write_index": true`. Reading a single document needs an alias of exactly one index. Other cases answer `400`. A write through an alias adds new fields to the mapping of the index it goes to.
- `require_alias=true` on a write, or `"require_alias": true` in a bulk action, answers `404` when the name is not an alias, and never creates an index.
- An alias and an index cannot share a name. To replace an index by an alias of the same name, send `remove_index` and `add` in one `POST /_aliases`.
- `"filter": {"term": {"tag": "db"}}` in an alias limits what a search, a count, `_explain`, `_delete_by_query` and `_update_by_query` through it see. It takes the clauses of the [Query DSL](#query-dsl) and doesn't change scores. As in Elasticsearch, `_doc`, `_source` and `_mget` ignore it.
- A request that names an index by several filtered aliases sees what any of the filters matches. It sees the whole index when it also names it directly, by a pattern or by an alias without a filter.
- Aliases with `routing`, `index_routing` or `search_routing` answer `400`.
- Dropping an index removes it from its aliases, and an alias disappears with its last index.

In SQL an alias is a view in the `es` schema with the columns `id` and `source`, the ID and the JSON of every document behind it. The view doesn't apply the `filter` of the alias; it shows it in a column of that name. It reads with the privileges of the role that queries it. Dropping or renaming an index's table with SQL updates its aliases.

## Writing documents

| Request | Writes |
|---|---|
| `PUT /<index>/_doc/<id>` | add or replace the document under that ID. `POST` works too |
| `PUT /<index>/_create/<id>` | add a document only if the ID is unused. `POST` works too |
| `DELETE /<index>/_doc/<id>` | remove one document |
| `POST /<index>/_update/<id>` | merge fields into a document or supply a document to insert if the ID is missing |
| `POST /<index>/_doc` | one document under a generated 20-character ID |
| `POST /<index>/_bulk` | many documents from NDJSON; `PUT` works too |
| `POST /_bulk` | write to the index each action names in `_index` |

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles/_doc/1 \
  -H 'Content-Type: application/json' \
  -d '{"title": "Postgres wire protocol explained", "tag": "db", "views": 120, "posted": "2026-09-01T10:00:00Z"}'
```

```json
{"_index":"articles","_id":"1","_version":1,"result":"created","_shards":{"total":1,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1}
```

- Indexing returns `201 created` for a new ID and `200 updated` for a replacement. Replacement removes fields omitted from the new document. Use `_create` or `?op_type=create` to get `409 version_conflict_engine_exception` if the ID already exists.
- Deleting a document returns `200 deleted` or, if the ID is absent, `404 not_found`.
- A write creates a missing index and adds new fields to the mapping, see [Dynamic mapping](#dynamic-mapping). Deleting from a missing index fails with `404 index_not_found_exception`.
- A document is one JSON object.
- An ID is at most 512 bytes and cannot be empty.
- Conditional writes are not supported: `if_seq_no`, `if_primary_term`, `version` and `version_type` fail with `400 action_request_validation_exception`.
- There are no ingest pipelines: a write with a `pipeline` URL parameter fails with `400 illegal_argument_exception`.
- When requests write the same document at the same time, each write replaces the one before it. A request that keeps losing to other writers fails with `429 es_rejected_execution_exception`, which clients retry.

A mapped field takes a single JSON value. An array fails with `400 document_parsing_exception`, and so does a value the field does not accept:

| Mapping type | Accepts |
|---|---|
| `text`, `match_only_text`, `keyword`, `wildcard`, `constant_keyword` | strings, and numbers and booleans as their JSON text |
| `long`, `integer`, `short`, `byte`, `unsigned_long` | numbers and numeric strings such as `"42"`, `"+42"` or `"007"` inside the type's range; a fraction is dropped, so `12.9` becomes `12` |
| `double`, `float`, `half_float`, `scaled_float` | numbers and numeric strings |
| `boolean` | `true`, `false`, `"true"`, `"false"` and `""`, which is `false` |
| `date` | what its [`format`](#date-formats) allows, converted to UTC. By default ISO 8601 strings and epoch milliseconds |
| `date_nanos` | the same, up to nanoseconds such as `2026-09-01T10:00:00.123456789Z` and `1788256800123.456789` |
| `ip` | strings with an IPv4 or IPv6 address |
| `geo_point` | `{"lat": 52.5, "lon": 13.4}`, `[13.4, 52.5]` with the longitude first, `"52.5,13.4"`, `"POINT (13.4 52.5)"`, a geohash and a GeoJSON `Point`. A height is ignored |
| `binary` | strings |
| `dense_vector` | an array of `dims` numbers, or their Base64 text |

`null` leaves the column NULL, and so does an empty string for a number.

### Partial updates

To mark an article as reviewed while keeping its title, tags and view count, send just the fields to change in `doc`.

```bash
curl -s -u postgres: -X POST http://127.0.0.1:9200/articles/_update/1 \
  -H 'Content-Type: application/json' \
  -d '{"doc":{"reviewed":true}}'
```

- Objects merge recursively. Arrays and scalar values replace the old value. Setting a field to `null` keeps the key in `_source` and clears its mapped column.
- A change returns `200 updated`. Sending the same fields again returns `200 noop`. Add `"detect_noop":false` alongside `doc` to write the document even when the fields match.
- A missing ID returns `404 document_missing_exception`. Add `"doc_as_upsert":true` to insert `doc`, or supply a separate `upsert` object to insert instead. Both return `201 created`. An existing document always takes its changes from `doc`.
- Changes that several requests make to the same document at the same time all apply. An update that keeps losing to other writers fails with `429 es_rejected_execution_exception`. `retry_on_conflict` is accepted and has no effect.
- Fields the request leaves out keep their exact text in `_source`, including the digits of large numbers.
- `"_source": true`, a field name, a list of names or an object with `includes` and `excludes` returns the document after the update under `get`. In the URL, `_source`, `_source_includes` and `_source_excludes` do the same. The request body wins over the URL.

### Deleting by query

`POST /<index>/_delete_by_query` deletes the documents that match a [query](#query-dsl):

```bash
curl -s -u postgres: 'http://127.0.0.1:9200/articles/_delete_by_query?refresh=true' \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"tag": "obsolete"}}}'
```

- `deleted` in the answer is the number of documents deleted. The request deletes all of them or, if it fails, none. With an [alias or several indices](#searching-several-indices), that holds for each index, one after another.
- `query` is required. `max_docs`, in the body or in the URL, limits the number of documents.
- A document that changes meanwhile is checked again, so `version_conflicts` is always `0`. When other requests keep changing the documents for about 10 seconds, the request fails with `409 version_conflict_engine_exception` and changes nothing in that index, with `conflicts` set to `abort` or `proceed`.
- `slices` can be `1` or `auto`, `requests_per_second` `-1` and `wait_for_completion` `true`. Other values of them, `routing`, `sort` and other keys and URL parameters that would change the result fail with `400`.

### Updating by query

`POST /<index>/_update_by_query` writes the documents that match a [query](#query-dsl) again, so that they get the fields and subfields that the [mapping](#changing-a-mapping) got after they were written:

```bash
curl -s -u postgres: -X POST 'http://127.0.0.1:9200/articles/_update_by_query?refresh=true' \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"tag": "search"}}}'
```

- Without a `query` it writes every document. `_source` stays as it is. A field that isn't mapped yet is [added to the mapping](#dynamic-mapping), as by any other write.
- `updated` in the answer is the number of documents written. The request writes all of them or none. With an [alias or several indices](#searching-several-indices), that holds for each index, one after another.
- A document that doesn't fit the mapping makes the request fail with `400`, and `failures` names the document and the reason.
- `max_docs`, `conflicts` and the other parameters work as in [`_delete_by_query`](#deleting-by-query). `script` and `pipeline` fail with `400`.

### Reindexing

`POST /_reindex` copies documents from one or several indices into another one, for example to give a field another type:

```bash
curl -s -u postgres: -X POST 'http://127.0.0.1:9200/_reindex?refresh=true' \
  -H 'Content-Type: application/json' -d '{
    "source": {"index": "articles", "query": {"term": {"tag": "search"}}, "_source": ["title", "posted"]},
    "dest": {"index": "articles-2"}
  }'
```

- `source` takes the `index`, which can be a name, a pattern, an alias or a list of them, a [`query`](#query-dsl) and a `_source` filter. `max_docs`, in the body or in the URL, limits the number of documents.
- `dest` is an index or an alias with a write index. The documents keep their IDs. One that is missing is created with [inferred types](#dynamic-mapping) when the first document is copied. To choose the types, create the index first. It can't be one of the sources.
- `created` and `updated` in the answer count the new and the replaced documents. When several sources have the same ID, the last one stays.
- With `"op_type": "create"`, a document whose ID exists in the destination is a conflict. The request then fails with `409`, and `failures` lists such documents. With `"conflicts": "proceed"` it skips and counts them in `version_conflicts`.
- The request copies all matching documents of a source index or none of them, one index after another. A document that doesn't fit the mapping of the destination makes it fail with `400`, and `failures` names the document and the reason. When other requests keep changing the documents that it replaces, it fails with `409` [as `_delete_by_query` does](#deleting-by-query).
- `source.size` only changes the number of `batches` in the answer. `remote`, `script`, `pipeline`, `sort`, `slice`, a `routing` that sets a value and an external `version_type` fail with `400`. `slices`, `requests_per_second` and `wait_for_completion` work as in [`_delete_by_query`](#deleting-by-query).

### Bulk requests

```bash
curl -s -u postgres: -X POST 'http://127.0.0.1:9200/articles/_bulk?refresh=true' \
  -H 'Content-Type: application/x-ndjson' --data-binary @- <<'EOF'
{"index": {"_id": "2"}}
{"title": "Search with BM25 ranking", "tag": "search", "views": 300, "posted": "2026-09-02T11:00:00Z"}
{"create": {"_id": "3"}}
{"title": "Hybrid search in one SQL query", "tag": "search", "views": 80, "posted": "2026-09-10T09:30:00Z", "draft": true}
EOF
```

```json
{"took":22,"errors":false,"items":[{"index":{"_index":"articles","_id":"2","_version":1,"result":"created",...,"status":201}},{"create":{"_index":"articles","_id":"3","_version":1,"result":"created",...,"status":201}}]}
```

`draft` is not in the mapping yet, so the request adds it as a `boolean`.

- Follow `index` or `create` with a document line. Follow `update` with the same request body as a [partial update](#partial-updates). A `delete` takes just one line. End the last line with a newline.
- Each action can set `_index`. The index in the URL supplies the default. One request can write to several indices, and operations on the same ID in an index run in order.
- A number or boolean in `_id` becomes its text representation. A missing or null `_id` on `index` or `create` generates a 20-character URL-safe ID. Generated IDs can share a prefix. Use the full ID for lookups and deletes.
- An empty ID string fails that item. Unsupported action parameters, such as `pipeline` and `version`, and missing `_id` values on `delete` or `update` fail the request before any write. `routing`, `_type` and `retry_on_conflict` are accepted and have no effect. `_source` on an `update` line returns the updated document, and wins over the URL, which wins over the request body. A parameter set to `null` counts as missing.
- Malformed action lines fail the request before any write. A valid request returns HTTP `200` with one result per action in request order. Check `errors` and each item's `status` and `error` before retrying. Other items can succeed when a document fails to parse or a `create` conflicts. If an ID in the request exists already and the role lacks `SELECT` on `_id`, every document for that index fails with `status: 403`.
- Deleting a missing ID returns an item with `status: 404` and `result: not_found` and does not set `errors`. Deleting from a missing index sets `errors`.

### Inspecting bulk requests in SQL

Use `sdb_es_bulk_actions(default_index, ndjson)` to check a bulk request without writing documents. Pass an empty string as the default index when every action specifies its own `_index`. The function returns one row per action. Order by `ordinal` to see the actions in request order, starting at 1.

<SqlLogicTest id="integrations/elasticsearch-api/bulk_actions" />

Within each index, repeating an ID starts another batch so that writes to that ID stay in order. `batch_start` gives the ordinal of the first action in the batch. For an update, `_source` holds the update request body. A delete has a NULL `_source`. An empty ID has an `error` and a NULL `batch_start`. Invalid action lines fail the whole query.

The function reads the action metadata and returns document lines as supplied. It does not check document mappings, index privileges or conflicts with stored documents. An omitted ID produces a fresh ID on every execution, including a later HTTP write.

### Applying bulk requests in SQL

Use `sdb_es_apply_bulk(default_index, ndjson)` to write documents from SQL. The arguments follow the same rules as `sdb_es_bulk_actions`. The following example uses an index named `articles_bulk` with a `title` field.

<SqlLogicTest id="integrations/elasticsearch-api/apply_bulk" />

Each row gives the request ordinal, action, index, document ID, result and error. The result is `created`, `updated`, `noop`, `deleted` or `not_found`. A failed item has a NULL result and an error message. A malformed action fails the whole statement before any writes.

The function runs with your privileges and requires `SELECT` on `_id` in addition to the write privileges listed above. The writes participate in the SQL transaction. Use `ROLLBACK` to undo successful actions. Filtering the output or limiting the rows you read can hide action results, and a query that needs no rows, such as one with `LIMIT 0`, writes nothing. Use the inspection function to preview a request.

The rest of the statement sees the indices as they were before the function ran. It cannot update or delete rows of an index the function wrote to; use a second statement for that.

### Refresh and request bodies

- `?refresh=true`, `?refresh=wait_for` or a bare `?refresh` on a write, `POST /<index>/_refresh` and `POST /_refresh` are accepted and change nothing: a document is searchable as soon as its write returns. See [Visibility](#visibility).
- A request body is at most 100 MiB, Elasticsearch's default `http.max_content_length`. A larger one gets `413`.
- A request body can be compressed. A body sent with `Content-Encoding` is decompressed before the request reaches the API; see [HTTP Compression](../reference/http-apis/index.md#compressed-request-bodies) for the codings and limits.

### URL parameters

A parameter Elasticsearch doesn't know fails with `400 illegal_argument_exception`, as in Elasticsearch, and so does a malformed value, such as `refresh=maybe` or `timeout=5` without a unit. Nothing is written then.

Parameters that would change the result in a way this API doesn't support fail with `400` too, for example `terminate_after`, or `require_data_stream=true` on a write. Parameters without an effect here, such as `routing`, `preference` or `wait_for_active_shards`, are accepted. `filter_path` is accepted, and the response stays complete.

## Reading documents

| Request | Answer |
|---|---|
| `GET /<index>/_doc/<id>` | the document under `_source`, with `"found": true`; a missing ID answers `404` with `"found": false` |
| `HEAD /<index>/_doc/<id>` | `200` if the document exists, `404` if not |
| `GET /<index>/_source/<id>` | the document alone; a missing ID answers `404` |
| `POST /<index>/_mget`, `POST /_mget` | the documents for `{"ids": [...]}` or `{"docs": [{"_index": ..., "_id": ...}]}`, in request order, each with its own `found`, or with an `error` if its index does not exist or its alias stands for several; `_index` is optional when the URL names one, and `GET` works too |

Add `?_source=false` to `_doc` and `_mget` to leave the document out, or [choose its fields](#choosing-fields).

`_source` is the document as sent for an index or create request and the full merged document after an update. The fields `_version` and `_seq_no` are fixed at `1` and `0`. Do not use them for concurrency control.

### Choosing fields

Searches, `_doc`, `_source` and `_mget` can return a part of the document. The values keep their exact text.

| Where | Form | Returns |
|---|---|---|
| body | `"_source": true`, `"_source": false` | the whole document, or no `_source` |
| body | `"_source": "title"`, `"_source": ["title", "author.*"]` | only these fields |
| body | `"_source": {"includes": [...], "excludes": [...]}` | the included fields, or all of them, without the excluded ones |
| URL | `_source=true`, `_source=false`, `_source=title,author.*` | the same as in the body |
| URL | `_source_includes=...`, `_source_excludes=...` | the included fields, or all of them, without the excluded ones |
| body | `"_source": {"exclude_vectors": false}` | the `dense_vector` fields too |
| URL | `_source_exclude_vectors=false` | the same |

- A dot leads into an object or into the objects of an array, and a name covers everything below it. `*` stands for any characters within a name and `**` for one or more names.
- When an excluded field has a wildcard, `*` also crosses dots, and an object left without fields stays as `{}`. Otherwise it is left out.
- An entry of `docs` in `_mget` can have its own `_source`, which counts instead of the one in the URL.
- A `dense_vector` field is also returned if a name or pattern of the included fields covers it.
- `GET /<index>/_source/<id>` with `_source=false` fails with `400`.

### Values of single fields

A search returns the values of single fields under `fields`, each in an array:

- `"fields": ["title", "t*", {"field": "posted", "format": "epoch_millis"}]` takes names and patterns. A date comes in the `format` of the entry, or else of the field. A value that `ignore_above` leaves out of a subfield is returned under `ignored_field_values`.
- `docvalue_fields` takes the same entries, but no `text` fields, and returns a `float` with the digits of a `double`.
- `stored_fields` leaves the document out unless it names `_source` or the request has a `_source` of its own. It returns the values of the fields it names or matches that have `"store": true` in the mapping. An index made by an older version doesn't know which fields had it, and returns none. `"_none_"` leaves out the `_id` as well. `_doc` and `_mget` accept it too, but fail with `400` if it names a field with `"store": true`.

Fields that are not in the mapping are left out. A name or pattern that reaches into an object fails with `400`. Of the metadata fields, only `_id` works, in `fields`. A scroll search cannot have `fields`, `docvalue_fields` `"stored_fields": "_none_"` or the value of a stored field.

## Indices in SQL

An index is a table in the `es` schema of the listener's database. The table has `_id` as its primary key, one column per mapped field and `_source`, which holds the full document. Fields added after the index was created come after `_source`. A `keyword` subfield has no column. The fields are indexed together in an [inverted index](../search/index.md) named `<index>$text`.

```text
postgres=# \d es.articles
                          Table "es.articles"
 Column  |            Type             | Collation | Nullable | Default
---------+-----------------------------+-----------+----------+---------
 _id     | text                        |           | not null |
 posted  | timestamp without time zone |           |          |
 tag     | text                        |           |          |
 title   | text                        |           |          |
 views   | bigint                      |           |          |
 _source | text                        |           |          |
Indexes:
    "articles_pkey" PRIMARY KEY,
    "articles$text"
```

Plain predicates go against the table. Full-text predicates go against the `<index>$text` index relation, as with [any inverted index](../search/index.md#querying-an-inverted-index):

```sql
SELECT _id, title, views FROM es.articles WHERE tag = 'search' ORDER BY views DESC;

SELECT _id, title, BM25(t.tableoid) AS score
FROM es."articles$text" AS t
WHERE title @@ 'search'
ORDER BY score DESC;
```

```text
 _id |             title              |   score
-----+--------------------------------+------------
 2   | Search with BM25 ranking       |  0.2268983
 3   | Hybrid search in one SQL query | 0.19128051
```

A table that you create with SQL in the `es` schema is an index too if it has the columns `_id` and `_source`. Its mapping follows from its columns and inverted indexes: a text column that an inverted index covers with a dictionary is a `text` field, any other text column a `keyword`, and a column that no inverted index covers has `"index": false`. New fields in documents are not added to it until its mapping says `"dynamic": true`. Everything else works as in an index made with this API.

Quote index names that contain `-`, `.` or `+`, as in `es."app-logs.v1"`. A row inserted with SQL needs the document JSON in `_source`, since that column is what the API returns as the document.

## Searching

`GET` or `POST` on `/<index>/_search` searches an index, and `/<index>/_count` counts its matches. Both also take an [alias](#aliases) or [several indices](#searching-several-indices).

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{"query": {"match": {"title": "search"}}}'
```

```json
{
  "took": 51,
  ...
  "hits": {
    "total": {"value": 2, "relation": "eq"},
    "max_score": 0.49917632,
    "hits": [
      {"_index": "articles", "_id": "2", "_score": 0.49917632,
       "_source": {"title": "Search with BM25 ranking", "tag": "search", "views": 300, "posted": "2026-09-02T11:00:00Z"}},
      {"_index": "articles", "_id": "3", "_score": 0.42081714,
       "_source": {"title": "Hybrid search in one SQL query", "tag": "search", "views": 80, "posted": "2026-09-10T09:30:00Z", "draft": true}}
    ]
  }
}
```

### Searching several indices

The path can name several indices, as in `/articles,notes/_search`:

| Path | Indices |
|---|---|
| `articles,notes` | each index or alias in the list |
| `logs-*` | every index whose name, or the name of one of its aliases, matches |
| `logs-*,-logs-2025*` | the same without the ones that match after `-` |
| `_all`, `*` or no index at all, as in `/_search` | every index |

| URL parameter | Default | Meaning |
|---|---|---|
| `ignore_unavailable` | `false` | skip names that do not exist instead of answering `404` |
| `allow_no_indices` | `true` | `false` answers `404` when a pattern matches nothing |
| `expand_wildcards` | `open` | `none` turns patterns off; the other Elasticsearch values work like `open` |

- Every index computes scores from its own statistics, as each Elasticsearch shard does, and `_shards.total` is the number of indices.
- A clause on a field that one of the indices does not map matches nothing there. A `sort` on such a field answers `400` without `unmapped_type`; an aggregation skips that index.
- A `keyword` subfield uses the `ignore_above` of each index. A `sort` or aggregation on a field that is `text` in one of the indices answers `400`.
- A `sort` or aggregation over a field combines different numeric types, except `unsigned_long` with others and `cardinality` over whole and fractional ones. Other different types answer `400`, and so does ordering by score when the queried field is `text` in one index and another type in another.
- `search_after` needs the same type of each `sort` field in every index. Otherwise it answers `400`.
- `scroll` takes one index.

### Request body

| Key | Accepts |
|---|---|
| `query` | the clauses below; without it every document matches |
| `knn` | the nearest vectors, alone or together with `query`; see [kNN search](#knn-search) |
| `size`, `from` | integers, `10` and `0` by default; `from + size` is at most 10000, or the `max_result_window` in the settings of the index |
| `sort`, `search_after` | see [Sorting and paging](#sorting-and-paging) |
| `collapse` | see [One hit per value](#one-hit-per-value) |
| `highlight` | see [Highlighting](#highlighting) |
| `_source` | the fields to return; see [Choosing fields](#choosing-fields) |
| `fields`, `docvalue_fields`, `stored_fields` | see [Values of single fields](#values-of-single-fields) |
| `aggs`, `aggregations` | see [Aggregations](#aggregations) |
| `min_score` | leaves out the documents that score less, also from the total and `aggs`, and with a `sort` too |
| `track_total_hits` | `true`, `false` or a number, `10000` by default; see [Counting hits](#counting-hits) |
| `explain` | `true` or `false`; see [Explaining scores](#explaining-scores) |

Any other key fails with `400 illegal_argument_exception`, for example `suggest` or `rescore`.

In the URL, `size`, `from`, `explain` and `stored_fields` override the body, `docvalue_fields` adds to it, `_source`, `_source_includes` and `_source_excludes` replace the `_source` of the body, `sort=views:desc,tag` sorts after the fields the body names, and `rest_total_hits_as_int=true` reports `hits.total` as a plain number. See [URL parameters](#url-parameters) for the rest. [`q`](#searching-with-the-url) replaces the `query` of the body.

`_count` accepts only `query` in its body and `min_score` in the URL.

### Searching with the URL

`q` takes a query in the [Lucene syntax](#lucene-syntax) in `/<index>/_search`, `/<index>/_count`, `/<index>/_delete_by_query`, `/<index>/_update_by_query` and `/<index>/_explain/<id>`:

```bash
curl -s -u postgres: 'http://127.0.0.1:9200/articles/_count?q=title:search%20AND%20views:>100'
```

- `df` is the field for words without one, as `default_field` in `query_string`. `default_operator`, `lenient` and `analyze_wildcard` are the same as there. Without `q`, these four fail with `400`.
- `q` replaces the `query` of the body. `_count` takes either a body or `q`, and `_explain` ignores `q` when there is a body.
- `analyzer` fails with `400`.

#### Counting hits

`hits.total` counts up to 10000 hits. When more documents match, it is `{"value": 10000, "relation": "gte"}`. `"track_total_hits": 500` moves that limit, `true` counts every match, and `false` leaves `total` out. The URL parameter of the same name counts instead of the one in the body.

A scroll counts every match, and so does `rest_total_hits_as_int=true`. Both refuse a number with `400`; `false` gives a plain total of `-1`, and fails in a scroll.

### Query DSL

| Clause | Form | Matches |
|---|---|---|
| `match_all` | `{}` | every document |
| `match` | `{"<field>": "text"}` or `{"<field>": {"query": "text", "operator": "and"}}`, with [fuzziness](#fuzziness) | on a `text` field, documents with any term of the analyzed text, or with all of them for `"operator": "and"`; on other fields, the exact value |
| `match_phrase` | `{"<field>": "text"}` or `{"<field>": {"query": "text", "slop": 2}}` | on a `text` field, the terms adjacent and in order, or up to `slop` moves away from that; on other fields, the exact value |
| `match_phrase_prefix` | `{"<field>": "text"}` or `{"<field>": {"query": "text", "max_expansions": 50}}` | on a `text` field, the phrase, whose last word can be longer; see [Phrases](#phrases) |
| `match_bool_prefix` | `{"<field>": "text"}` or `{"<field>": {"query": "text", "operator": "and"}}`, with `minimum_should_match` and [fuzziness](#fuzziness) | on a `text` field, what `match` finds, with the last word as a `prefix`, unless something follows it, such as a space; a `keyword` field takes the text as one `prefix` |
| `term` | `{"<field>": value}` or `{"<field>": {"value": value}}` | the exact value; on a `text` field, documents with that very term, so `"Quick"` and `"quick fox"` find nothing and `"quick"` does |
| `range` | `{"<field>": {"gte": a, "lt": b}}` with any of `gt`, `gte`, `lt` and `lte` | values inside the bounds; on a `text` field, documents with a term between them, compared as given, so `"gte": "Q"` finds terms that `"gte": "q"` doesn't |
| `terms` | `{"<field>": [value, ...]}`, up to 65536 values | any of the exact values; on a `text` field, documents with any of the terms as given |
| `exists` | `{"field": "<field>"}` | documents with a value in the field |
| `ids` | `{"values": ["1", "2"]}` | the documents with these IDs |
| `geo_distance` | `{"distance": "10km", "<field>": {"lat": 52.5, "lon": 13.4}}` | points of a `geo_point` field at most this far away; see [Geo queries](#geo-queries) |
| `geo_bounding_box` | `{"<field>": {"top_left": {"lat": 53, "lon": 13}, "bottom_right": {"lat": 52, "lon": 14}}}` | points of a `geo_point` field in the box |
| `prefix` | `{"<field>": "te"}` or `{"<field>": {"value": "te", "case_insensitive": true}}` | on a `keyword` field, values that start with the text; on a `text` field, documents with a term that does |
| `wildcard` | `{"<field>": "t?s*"}` or `{"<field>": {"value": "t?s*", "case_insensitive": true}}` | the same for a whole value or term, where `?` stands for one character, `*` for any number of them and `\` takes the next character literally |
| `regexp` | `{"<field>": "te.*"}` or `{"<field>": {"value": "te.*", "flags": "ALL", "case_insensitive": true}}` | the same for a [regular expression](#regular-expressions) |
| `fuzzy` | `{"<field>": "tset"}` or `{"<field>": {"value": "tset", "fuzziness": 1}}`, with `transpositions` | documents with a term of a `text` or `keyword` field that is close to the text; see [Fuzziness](#fuzziness) |
| `multi_match` | `{"query": "text", "fields": ["<field>", "<field>^2"]}`, with `type`, `operator` and `fuzziness` | what `match` finds in any of the fields; see [Several fields](#several-fields) |
| `query_string` | `{"query": "title:search AND views:>100"}` | what a query in the [Lucene syntax](#lucene-syntax) describes |
| `simple_query_string` | `{"query": "search + engine*", "fields": ["title"]}` | the same for a [simple query](#simple-queries), which has no syntax errors |
| `constant_score` | `{"filter": {<query>}, "boost": 2}` | what the query in `filter` finds, each document with the `boost` as its score |
| `dis_max` | `{"queries": [{<query>}, ...], "tie_breaker": 0.3}` | what any of the queries finds. A document scores as the best of them does, plus the `tie_breaker`, `0` by default, times the scores of the others |
| `function_score` | `{"query": {<query>}, "functions": [...]}` | what the `query` finds, everything by default, with [scores that functions change](#changing-scores) |
| `bool` | `must`, `filter`, `must_not`, `should` and `minimum_should_match` | see [Bool queries](#bool-queries), and [Elasticsearch bool query in SQL](../get-started/migration/elasticsearch/bool-query.md) for the same queries in SQL |

A clause on a `text` field, other than `exists`, is a full-text clause. The rest of this page uses that name.

- Every clause but `multi_match`, `query_string`, `simple_query_string`, `constant_score`, `dis_max`, `function_score` and `bool` names at most one field. A field that is not in the mapping matches nothing.
- A clause on a `keyword` subfield, such as `title.keyword`, works as on any `keyword` field. A value that `ignore_above` leaves out of it matches nothing there, not even `exists`.
- On a `text` or `keyword` field, a number or boolean is compared as its JSON text, so `{"term": {"code": 42}}` matches `"42"` and not `"042"`.
- On a numeric field, a quoted number is compared as that number, without rounding: `{"term": {"views": "120.5"}}` matches no `long`, and `{"range": {"views": {"gt": "119.5"}}}` starts at 120.
- Malformed numeric values fail with `400 parsing_exception` for both `_search` and `_count`.
- A value for a `date` field is a string in the `format` of the field, or in the one that a `range` names with `format`. A number is epoch milliseconds, unless a `range` has a `format`, and makes the other bound of its `range` epoch milliseconds too. Both can be [date math](#date-math), such as `now-30d`.
- As in Elasticsearch, a date stands for all the time it leaves open: `"2026-09-02"` is the whole day and `"2026-09-02T10:30:00Z"` the whole second, while `"2026-09"` and `"2026"` are the first day of the month and of the year. `term` finds every document in it, `gte` starts and `lt` ends at its beginning, and `lte` ends and `gt` starts at its end.
- Every clause, also `match_all` and `bool`, takes a `boost` from `0` to `1e30`, which multiplies its score. It stands beside `value` or `query`, as in `{"term": {"tag": {"value": "db", "boost": 2}}}`, and beside the field in `terms`, `exists`, `ids`, `multi_match`, `query_string`, `simple_query_string`, `constant_score`, `dis_max`, `function_score` and `bool`. In `function_score` it multiplies the score of the `query`, before the functions.
- Of the metadata fields, queries take `_id` and `_index`, which is the name of the index and not of an alias. The others fail with `400`, also in `sort` and `aggs`, for example `_seq_no` and `_version`.
- Other clause types fail with `400`, for example `nested`. Parameters beyond the ones in the table fail the same way, for example `rewrite`.
- A text without a single word, such as `"..."`, matches nothing in a full-text clause.
- On an `ip` field `term`, `terms`, `match` and `query_string` also take a network such as `10.0.0.0/8` or `2001:db8::/32`, the bounds of a `range` only addresses.
- `prefix`, `wildcard` and `regexp` on a field that is a number, a date, an `ip` or a `boolean` fail with `400 query_shard_exception`, and so does any of them on `_id`. The text is not analyzed: on a `text` field, whose terms are lowercase, `"Te"` finds nothing without `case_insensitive`. With it, a character after `\` in a `wildcard` keeps its case on a `text` field.
- Accents count, so `{"match": {"title": "cafe"}}` does not find `Café`, unless the [analyzer](#text-analysis) of the field folds them. `term`, `terms`, `range`, `prefix`, `wildcard`, `regexp` and `fuzzy` compare with the terms that the analyzer left in the index.
- A query that names a field with objects, arrays or a dotted name, also with a pattern such as `*`, fails with `400`.
- `exists` finds an empty string, but not `null`.

### Date math

A date in a query can be computed: `now`, or a date followed by `||`, and then any number of steps.

```json
{"range": {"published": {"gte": "now-30d/d", "lt": "now/d", "time_zone": "Europe/Paris"}}}
```

- `+1M` adds and `-1M` subtracts, and `/M` rounds. The units are `y`, `M`, `w`, `d`, `h` or `H`, `m` and `s`, and the number is `1` if there is none: `"2026-01-01||+1M/d"`. Weeks start on Monday.
- A rounded date is the whole unit: `gte` starts and `lt` ends at its beginning, and `lte` ends and `gt` starts at its end. `term`, `terms` and `match` find every document in it.
- `now` is the same instant in the whole request, on every index, and on all pages of a scroll.
- `time_zone` in `range` and `query_string` is an offset such as `+01:00` or a name such as `Europe/Paris`. It applies to dates that don't name an offset themselves, and days, weeks, months and years begin by its clock.
- The result has to be less than about 270,000 years away from 1970.

### Geo queries

```json
{"query": {"bool": {"filter": [
  {"geo_distance": {"distance": "10km", "place": {"lat": 52.5, "lon": 13.4}}},
  {"geo_bounding_box": {"place": {"top": 53, "left": 13, "bottom": 52, "right": 14}}}
]}}}
```

- A point is written as in a [document](#field-types), but without a height and not as GeoJSON.
- `distance` is a number in the `unit`, meters by default, or a string with its own unit: `mm`, `cm`, `m`, `km`, `in`, `ft`, `yd`, `mi`, `nmi` or `NM`, or the full names such as `kilometers`. The hits are the ones Elasticsearch finds, also next to a pole and across the date line.
- A box takes two opposite corners, the four sides `top`, `left`, `bottom` and `right`, or `"wkt": "BBOX (13, 14, 53, 52)"` with west, east, north and south. A geohash as a corner stands for that corner of its cell. A box whose left side is east of its right side crosses the date line.
- A match scores `1.0`, or the `boost`.
- `ignore_unmapped`, `distance_type` and `validation_method` are accepted. A point outside of the valid latitudes and longitudes fails with `400`, whatever `validation_method` says.
- `geo_shape`, `geo_polygon` and `geo_grid` fail with `400`.

### kNN search

`knn` finds the documents whose vectors are the nearest to `query_vector`:

```json
{"knn": {"field": "embedding", "query_vector": [0.1, 0.7, 0.2], "k": 10, "num_candidates": 100, "filter": {"term": {"tag": "db"}}}}
```

- `k` is the number of documents to find, `size` by default. `hits.total`, `sort`, `aggs` and paging see only these.
- `num_candidates` is how many documents the search considers, at least `k` and at most 10000. More of them make it slower and more exact. A search can consider more than it asks for.
- `filter` takes a clause of the Query DSL or an array of them. The search finds the `k` nearest of the documents that match, and the filter doesn't change scores.
- `similarity` leaves out the documents found that are less similar: farther away than that for `l2_norm`, and with a smaller cosine or product for the others.
- The score is `1 / (1 + distance²)` for `l2_norm`, `(1 + cosine) / 2` for `cosine`, `(1 + product) / 2` for `dot_product`, and for `max_inner_product` `product + 1`, or `1 / (1 - product)` for a negative one. `boost` multiplies it.
- `knn` can be a list of searches, and stand beside a `query`. The hits are what any of them finds, and a document scores the sum of what they give it.
- `knn` is also a clause of a query, such as in `bool`, with the same parameters. `k` is by default the `size` of the search, at most `num_candidates`. In a search over several indices each one gives its own `k` neighbors.
- With a `query`, several searches or as a clause, each `knn` runs before the rest of the request, as a statement of its own. A document that is deleted in between is missing from the hits, and one that changes in between is scored by its old vector.
- `knn` beside `query` fails with `400` in a scroll and over several indices, the clause doesn't. So do `query_vector_builder`, `rescore_vector`, `visit_percentage`, `inner_hits` and `_name`.

### Phrases

`slop` in `match_phrase` is how many places the words may be moved in all to make up the phrase, `0` by default and at most 65535.

- `"quick fox"` with a `slop` of `1` finds `quick brown fox`, and with `2` also `fox quick`.
- The closer the words are, the higher a document scores.
- A phrase with a `slop` that repeats a word, such as `"new york new"`, finds the same documents as in Elasticsearch, but can score them differently.

`match_phrase_prefix` finds `quick brown fox` for `"quick br"`. The last word stands for the first `max_expansions` words of the index that begin with it, in alphabetical order, `50` by default and at most 1024. Together with a `slop`, and on a subfield or a field that is not `text`, it fails with `400`.

### Fuzziness

`fuzziness` in `match`, `multi_match` and `fuzzy` finds terms a few edits away. An edit adds, removes or replaces a character, or swaps two neighbours.

- `fuzziness` is `0`, `1`, `2` or `"AUTO"`, which allows no edit in terms of up to two characters, one in terms of up to five and two in longer ones. `"AUTO:4,8"` moves these limits to 4 and 8. It is `"AUTO"` by default in `fuzzy`, and off in `match` and `multi_match`.
- With `"transpositions": false`, called `fuzzy_transpositions` in `match` and `multi_match`, a swap counts as two edits.
- `prefix_length` is the number of characters at the beginning that have to be equal, `0` by default.
- A word stands for the `max_expansions` closest terms of the index, `50` by default and at most 1024. Of equally close terms, the alphabetically first count.
- A closer term scores higher. All terms of a word score by the rarity of the most frequent of them.
- When two words of a `match` stand for the same term, its score can differ slightly from Elasticsearch, where it depends on the running node.
- `fuzzy` does not analyze the text, so on a `text` field a capital letter counts as an edit.
- `fuzziness` needs a `text` or `keyword` field with an index. On a subfield, on a field with `ignore_above` or a `normalizer`, and on every other field it fails with `400`. So does a scored clause with `fuzziness` on a field with a `similarity`.

### Regular expressions

`regexp` takes the syntax of Elasticsearch. An expression has to match the whole term, or the whole value of a `keyword` field.

- `.`, `?`, `+`, `*`, `{2}`, `{1,3}`, `|`, `(...)`, `[a-c]`, `[^a]`, `"text"`, `@` for any text, and the classes `\d`, `\D`, `\s`, `\S`, `\w` and `\W` work as in Elasticsearch. `^` and `$` are plain characters.
- The operators `&`, `~`, `<1-5>` and `#` fail with `400`. Escape them with `\`, or set `"flags": "NONE"`, to match the characters themselves.
- With `case_insensitive`, a range such as `[a-c]` still matches only what it names.
- An expression has at most 1000 characters.

### Several fields

`multi_match` looks for the same text in several fields. A number after `^` multiplies the field's score.

| `type` | In each field, the text is what it is in | Score |
|---|---|---|
| `best_fields`, the default | `match` | that of the best field |
| `most_fields` | `match` | the sum of the fields |
| `phrase` | `match_phrase`, with `slop` | that of the best field |
| `phrase_prefix` | `match_phrase_prefix`, with `max_expansions` | that of the best field |
| `bool_prefix` | `match_bool_prefix` | the sum of the fields |

- `tie_breaker`, a number from `0` to `1`, is the share of the score of the other fields that is added to that of the best one. It is what the type says by default: `0` for the best field alone, `1` for the sum.
- `"operator": "and"` requires all terms in one field.
- Other types, such as `cross_fields`, fail with `400`.
- `fields` is required and takes names, without wildcards.

### Lucene syntax

`query_string` and the `q` URL parameter take one text that describes the whole query.

| Syntax | Matches |
|---|---|
| `quick fox` | any of the words, or all of them with `"default_operator": "AND"` |
| `"quick fox"`, `"quick fox"~2` | the phrase, or its words up to 2 moves away from it; see [Phrases](#phrases) |
| `title:fox`, `title:(quick fox)` | in that field |
| `quick AND fox`, `quick OR fox`, `NOT fox` | also written `&&`, `\|\|` and `!`; the words are in capitals |
| `+quick -fox` | `quick` is required and `fox` excluded |
| `(quick OR lazy) AND fox` | groups |
| `qu?ck`, `qu*` | terms by [`wildcard` and `prefix`](#query-dsl) |
| `/qu.*k/` | terms by a [regular expression](#regular-expressions) |
| `quikc~`, `quikc~1` | terms a few edits away; see [Fuzziness](#fuzziness) |
| `views:[10 TO 20]`, `views:{10 TO *}`, `views:>=10` | ranges, where `[` and `]` include the bound, `{` and `}` leave it out, and `*` leaves it open |
| `title:*`, `_exists_:title`, `*:*` | documents with a value in the field, or all |
| `quick^2` | the same with twice the score, also behind a phrase or a group |

`\` takes the next character literally. It is needed before `+ - ! ( ) : ^ [ ] " { } ~ * ? \ /`.

- As in Lucene, `AND` and `OR` have no precedence: `a OR b AND c` requires `b` and `c`. Use parentheses.
- Words without a field search `default_field` or `fields`, one of which can be given. `fields` takes names with `*` and a weight, such as `["title^2", "tag*"]`, and a document scores as its best field does, or as their sum with `"type": "most_fields"`. Other types fail with `400`.
- Without either, they search every field of the mapping.
- A value that a field can't hold, such as `views:many`, fails with `400`. With `"lenient": true`, which is the default when every field is searched, it matches nothing.
- Words are analyzed. In a range, `wildcard`, `prefix` or fuzzy term on a `text` field, only what the [analyzer](#text-analysis) of the field does to letters is applied, such as lowercasing. `"analyze_wildcard": true` analyzes a `prefix`.
- `fuzziness`, `fuzzy_prefix_length`, `fuzzy_max_expansions` and `fuzzy_transpositions` apply to the terms with `~`, `minimum_should_match` to the clauses outside of parentheses. `"allow_leading_wildcard": false` refuses `*ck`.
- A text that breaks the syntax, such as `fox AND`, fails with `400 query_shard_exception`.
- A date can be [date math](#date-math), such as `published:[now-30d TO *]`. Outside of quotes and ranges, write `/` as `\/`. `time_zone` works as in `range`, except for a date in quotes or in the fields of `fields`, which stays in UTC.
- `phrase_slop` is the distance of the phrases that don't name one, `0` by default.
- Parameters not named here fail with `400`.

### Simple queries

`simple_query_string` is for text that users type. It never fails because of the syntax: what isn't an operator in its place is ignored.

| Syntax | Matches |
|---|---|
| `quick fox` | any of the words, or all of them with `"default_operator": "AND"` |
| `quick + fox`, `quick \| fox`, `-fox` | both, any, or documents without the word |
| `"quick fox"`, `"quick fox"~2`, `qu*`, `quikc~1`, `(quick \| lazy) + fox` | a phrase, one with a distance, a beginning, a few edits, a group |

- `-fox` matches every document without `fox`, so `quick -fox` finds these in addition to `quick`. Use `quick + -fox`, or the operator `AND`, to exclude.
- `fields` works as in [`query_string`](#lucene-syntax), but the scores of the fields add up.
- `flags` names the operators to use, for example `"AND|OR|PREFIX"`: `ALL`, `NONE`, `AND`, `OR`, `NOT`, `PREFIX`, `PHRASE`, `PRECEDENCE`, `ESCAPE`, `WHITESPACE`, `FUZZY`, `NEAR` and `SLOP`.
- `lenient`, `analyze_wildcard`, `minimum_should_match`, `fuzzy_prefix_length`, `fuzzy_max_expansions` and `fuzzy_transpositions` are the same as in `query_string`. Other parameters fail with `400`.

### Bool queries

- `must` and `filter` both require all their clauses. The clauses of `must` add to the score, those of `filter` and `must_not` don't.
- `must_not` excludes the documents that match any of its clauses. A document without the field doesn't match a clause on it, so it stays.
- `should` clauses add to the score of the documents they match. Next to a `must` or `filter` clause they are optional. Without one, at least one `should` clause has to match.
- `minimum_should_match` sets how many `should` clauses have to match, as in Elasticsearch: a number such as `2`, a number that may be missing such as `-1`, a percentage such as `"75%"` or `"-25%"`, or conditions such as `"2<-25% 9<-3"`. With `0`, at least one still has to match unless there is a `must` or `filter` clause.
- Each group takes one clause or an array of clauses.

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "query": {
    "bool": {
      "must":   [{"match": {"title": "search"}}],
      "filter": [{"range": {"views": {"gte": 100}}}]
    }
  },
  "_source": false
}'
```

```json
{...,"hits":{"total":{"value":1,"relation":"eq"},"max_score":0.49917632,"hits":[{"_index":"articles","_id":"2","_score":0.49917632}]}}
```

### Scores

- A query with a full-text clause and no `sort` is ranked by [BM25](../search/relevance.md), with the scores Elasticsearch computes on one shard: hits come in score order, `_score` is the BM25 score and `max_score` the highest one. As in Elasticsearch, it is 2.2 times what `BM25` returns in SQL.
- `terms`, `prefix`, `wildcard`, `regexp`, `range`, `exists`, `ids` and `match_all`, and `term` and `match` on numbers, dates and `_id`, add their `boost`, `1.0` by default, to the score of a document they match.
- `term` and `match` on a `keyword` or `boolean` field add the rarity of the value, as in Elasticsearch, where they can change the order of the hits, such as in `should`. Where every hit matches the clause, it adds its `boost` instead, `1.0` by default, so `_score` differs from Elasticsearch by the same amount in every hit. `min_score` compares with the score Elasticsearch computes.
- A query with nothing but `filter` and `must_not` clauses scores `0.0`.
- In a `should` with clauses on fields other than `text`, hits come in score order too, which takes reading all matching documents. In `filter`, the same clauses don't.
- With a `sort`, `max_score` is `null`, and so is `_score` unless `sort` names `_score`.

### Changing scores

`function_score` computes a factor for every document that its `query` finds and combines it with the score:

```json
{"function_score": {
  "query": {"match": {"title": "search"}},
  "functions": [
    {"filter": {"term": {"tag": "db"}}, "weight": 2},
    {"field_value_factor": {"field": "views", "modifier": "log1p", "missing": 0}},
    {"gauss": {"published": {"origin": "now", "scale": "30d"}}, "weight": 1.5}
  ],
  "score_mode": "sum",
  "boost_mode": "multiply"
}}
```

| Function | Value |
|---|---|
| `weight` | the number. Beside another function, it multiplies that one |
| `field_value_factor` | the number, date or boolean in `field`, or `missing` without one, times `factor`, through the `modifier`: `none`, `log`, `log1p`, `log2p`, `ln`, `ln1p`, `ln2p`, `square`, `sqrt` or `reciprocal` |
| `random_score` | a number from `0` to `1`, a new one for every request. With a `seed` it stays the same for the same value of `field`, `_id` by default |
| `gauss`, `exp`, `linear` | `1` up to `offset` away from `origin`, falling to `decay`, `0.5` by default, at the distance `scale` after that. The field is a number, a `date` with an `origin` that can be [date math](#date-math), `now` by default, and a `scale` such as `10d`, or a `geo_point` with a `scale` such as `5km` |

- A function with a `filter` counts only for the documents it matches. A document that no function counts for has the factor `1`.
- `score_mode` combines the functions: `multiply`, the default, `sum`, `avg`, weighted by `weight`, `first`, `max` or `min`. `max_boost` is the most that the factor can be.
- `boost_mode` combines the factor with the score: `multiply`, the default, `sum`, `avg`, `max`, `min` or `replace`.
- A single function can stand in place of `functions`.
- A document without a value in the field of `field_value_factor` fails the search without `missing`, and so does a negative value.
- The numbers of `random_score` are not the ones that Elasticsearch computes for the same `seed`. Paging through hits in their order needs a `seed`.
- Every document that the `query` finds is scored to find the best ones, which takes longer than the same `query` alone when it finds many. Beside other clauses with a score, as in the `must` of a `bool`, its documents are looked up a second time.
- `script_score`, `min_score`, `multi_value_mode`, several fields in one `gauss`, `exp` or `linear`, and these on a `date_nanos` field fail with `400`.

### Explaining scores

With `"explain": true`, each hit carries an `_explanation`: how its BM25 score was computed, clause by clause, in Elasticsearch's layout of `value`, `description` and `details`, as [`ts_explain_json`](../reference/sql/functions/search/scoring.md#ts_explain) returns it. Its `value` equals the hit's `_score`. What clauses on fields other than `text` add is one constant, and a query with a `sort` still explains the BM25 score its hits would have. A scroll search cannot have `explain`, nor can a `function_score` whose `query` has a BM25 score.

`GET` or `POST` on `/<index>/_explain/<id>` explains one document for the `query` in the body, the only key it accepts:

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_explain/2 \
  -H 'Content-Type: application/json' -d '{"query": {"match": {"title": "search"}}}'
```

The answer has `"matched": true` and the `explanation`, or `"matched": false` when the document does not match the query. A missing ID answers `404` with `"matched": false`, and a request without a `query` answers `400`.

### Sorting and paging

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{"sort": [{"views": "desc"}], "size": 2, "_source": false}'
```

```json
{...,"hits":{"total":{"value":3,"relation":"eq"},"max_score":null,"hits":[{"_index":"articles","_id":"2","_score":null,"sort":[300]},{"_index":"articles","_id":"1","_score":null,"sort":[120]}]}}
```

- `sort` takes a field name (ascending), `{"<field>": "desc"}`, `{"<field>": {"order": "desc"}}` or an array of these.
- `_score` sorts by the score, best first unless the order is `asc`, alone or together with fields. `search_after` fails with `400` then.
- `{"_geo_distance": {"<field>": {"lat": 52.5, "lon": 13.4}, "order": "asc", "unit": "km"}}` sorts a `geo_point` field by the distance to a point. The `sort` value is the distance in the `unit`, meters by default, and `"Infinity"` for a document without a point, which comes first when the order is `desc`.
- `_doc` alone is the cheapest order: the hits come as they are read, and `sort` holds the position of the hit. The order can differ between two searches, so `search_after` fails with `400` then. Use a [scroll](#scroll) to read everything.
- `_shard_doc`, and `_doc` beside other fields or descending, sort by the order in which the documents are stored. Their values grow but have gaps, and they change when the index is compacted.
- Documents without a value sort last in both directions. `"missing": "_first"` puts them first, and `"missing": <value>` sorts them as if they had that value. It is a number for numeric fields, epoch milliseconds for a `date`, nanoseconds for a `date_nanos`, `0` or `1` for a `boolean`, and text for a `keyword`. A value that does not fit the type fails with `400`, and so does any value for an `ip` or `unsigned_long`.
- `"unmapped_type": "long"` lets a `sort` name a field that is not in the mapping. Its documents sort like documents without a value of that type.
- `mode` accepts `min`, `max`, `avg`, `sum` and `median` and changes nothing, because a field holds one value.
- Each hit carries its `sort` values, with dates as epoch milliseconds, a `date_nanos` as nanoseconds and booleans as `1` and `0`. A missing value is `null` for a string, an `ip` and a date with a `format`. For other types it is the value Elasticsearch puts there: the largest or smallest number of the type, or `"Infinity"` or `"-Infinity"`.
- Dates sort by the millisecond when another field follows them.
- Sorting by a `text` field fails with `400 illegal_argument_exception`. Sort by its `keyword` subfield.
- Sorting by a field that is not in the mapping without `unmapped_type` fails with `400 query_shard_exception`. Other sort parameters, such as `numeric_type` and `nested`, fail with `400`.
- `from` and `size` reach at most 10000 hits deep, or as deep as the `max_result_window` in the settings of the index. Use `search_after` or a [scroll](#scroll) to read further.
- `search_after` takes the `sort` values of the last hit of a page, one per field, and returns the hits behind it. Hits with exactly these values are skipped, so end `sort` with a field that is different in every document. `hits.total` and the aggregations still cover every match.
- `search_after` requires a `sort`, cannot be used with `from`, in a scroll or on a `text` field, and fails with `400` otherwise.

### One hit per value

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{"collapse": {"field": "tag"}, "sort": [{"views": "desc"}]}'
```

`collapse` returns only the first hit, in the order of the search, for each value of a `keyword` or numeric field. Each hit shows the value under `fields`.

- Hits without a value count as one group.
- `from` and `size` count groups. `hits.total` and the aggregations still cover every match.
- Hits that sort alike keep the order of the documents.
- `search_after` needs the collapsed field as the only `sort`. A scroll and a search with one `knn` and no `query` cannot have `collapse`, and `inner_hits` is not supported. All of them fail with `400`.
- Several indices can be searched if each maps the field, with types that go together.
- A collapsed search looks at every match, so it takes longer than the same search without `collapse`. Its memory grows with the number of different values, to about 500 MB for a million of them.

### Highlighting

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "query": {"match": {"title": "search"}},
  "highlight": {"fields": {"title": {}}}
}'
```

Each hit gets a `highlight` with the parts of the fields that the query matched, `{"title": ["<em>Search</em> with BM25 ranking"]}`. A hit without a match in any of the fields has none.

| Option | Default | Meaning |
|---|---|---|
| `fields` | | the fields, as an object or an array of objects with one field each; `*` stands for any characters. Each field can have options of its own |
| `pre_tags`, `post_tags` | `<em>`, `</em>` | what goes before and after a match, a string or an array of which the first counts |
| `tags_schema` | `default` | `styled` starts a match with `<em class="hlt1">` |
| `fragment_size` | `100` | how long a fragment should be, in characters. `0` returns whole sentences |
| `number_of_fragments` | `5` | the most fragments of a field. `0` returns the whole value |
| `order` | `none` | `score` puts the best fragment first instead of the first one in the text |
| `no_match_size` | `0` | returns that much of the start of a field without a match |
| `require_field_match` | `true` | `false` marks in a `text` field also what the query looks for in other `text` fields |
| `highlight_query` | the `query` | what to mark instead |
| `encoder` | `default` | `html` escapes the text, but not the tags |

- Fields of the types `text`, `match_only_text` and `keyword` are highlighted, and their subfields. Other fields are left out, and fail with `400` if they have a `no_match_size`.
- A `text` field marks the words that the analyzer finds, so `Café` is marked for `cafe` with an analyzer that ignores accents. `match_phrase` and `match_phrase_prefix` mark the phrase as one, with the words in between if it has a `slop`, and `prefix`, `wildcard`, `regexp`, `fuzzy` and `range` mark the words they match. A `keyword` field is marked whole.
- What `must_not` excludes is not marked, and `match_all`, `exists`, `knn` and the filters of `function_score` mark nothing. Elasticsearch marks only the conditions that hold for the document. SereneDB marks the words of the others too, for example `fox` for `(fox AND lazy) OR dog` in a text without `lazy`.
- Fragments start and end at sentences and, in a long sentence, at words. Which of many fragments are the best can differ from Elasticsearch when the query has phrases or patterns. Around a phrase with a `slop` or one that runs over the end of a sentence, a fragment can also start or end elsewhere.
- A text of more than 1000000 characters fails with `400`.
- `require_field_match: false` needs `text` fields with the same analyzer. Elasticsearch then marks the words of a phrase one by one; SereneDB still marks the phrase as one. What the query looks for in `keyword` fields is never marked in `text` fields, nor the other way around.
- The types `plain` and `fvh`, the `boundary_scanner` `word`, `boundary_scanner_locale`, `matched_fields` and `max_analyzed_offset` fail with `400`, and so does a highlight in a scroll.
- Only the hits of the page are highlighted. The text comes from the stored column and is analyzed again.

### Aggregations

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "size": 0,
  "aggs": {
    "tags":   {"terms": {"field": "tag"}},
    "weekly": {"date_histogram": {"field": "posted", "calendar_interval": "week"}},
    "views":  {"sum": {"field": "views"}}
  }
}'
```

```json
"aggregations": {
  "tags": {
    "doc_count_error_upper_bound": 0,
    "sum_other_doc_count": 0,
    "buckets": [{"key": "search", "doc_count": 2}, {"key": "db", "doc_count": 1}]
  },
  "weekly": {
    "buckets": [
      {"key_as_string": "2026-08-31T00:00:00.000Z", "key": 1788134400000, "doc_count": 2},
      {"key_as_string": "2026-09-07T00:00:00.000Z", "key": 1788739200000, "doc_count": 1}
    ]
  },
  "views": {"value": 500.0}
}
```

| Type | Parameters | Result |
|---|---|---|
| `terms` | `field`, `size` (10 by default), `order`, `min_doc_count`, `include`, `exclude`, `missing`, `format` of a date | `buckets` with the largest `doc_count` first; `sum_other_doc_count` counts the rest. A date is a `key` in epoch milliseconds and a boolean `1` or `0`, both with a `key_as_string` |
| `date_histogram` | a `date` or `date_nanos` `field`, `calendar_interval` or `fixed_interval`, `time_zone`, `offset`, `min_doc_count`, `extended_bounds`, `format`, `keyed`, `order`, `missing` | `buckets` with `key` in epoch milliseconds and `key_as_string` |
| `histogram` | a numeric `field`, `interval`, `offset`, `min_doc_count`, `extended_bounds`, `keyed`, `order`, `missing` | `buckets` with the lower end as `key` |
| `range` | a numeric `field`, `ranges` with `from`, `to` and `key`; `keyed`, `missing` | `buckets` in the order of their ends. `from` is inside its range and `to` is not |
| `date_range` | a `date` or `date_nanos` `field`, the same parameters, `format`, `time_zone` | the same, also with `from_as_string` and `to_as_string` |
| `min`, `max`, `avg`, `sum` | a numeric, `date` or `boolean` `field` | `value`, a floating-point number. Dates count as epoch milliseconds and booleans as `1` and `0`, both with a `value_as_string` |
| `extended_stats` | a numeric `field`, `sigma` (2 by default), `missing` | what `stats` has, `sum_of_squares`, the variance, the standard deviation and its bounds |
| `percentiles` | a numeric, `date` or `boolean` `field`, `percents`, `keyed`, `missing` | `values`, exact ones, between two documents by linear interpolation |
| `stats` | the same `field` | `count`, `min`, `max`, `avg` and `sum`, for dates and booleans also `min_as_string` and so on |
| `filter` | a query | `doc_count`, the number of documents that match it as well |
| `filters` | `filters`, an object or an array of queries; `other_bucket`, `other_bucket_key`, `keyed` | `buckets` with the `doc_count` of each query, and of the documents that match none |
| `missing` | `field` | `doc_count`, the number of documents without a value |
| `value_count` | `field` | `value`, the number of documents with a value |
| `cardinality` | `field` | `value`, an approximate number of distinct values. `precision_threshold` is accepted and has no effect |

- `calendar_interval` is one of `second`, `minute`, `hour`, `day`, `week`, `month`, `quarter` or `year`, or the short forms `1s`, `1m`, `1h`, `1d`, `1w`, `1M`, `1q` or `1y`. Weeks start on Monday. `fixed_interval` is a number of `ms`, `s`, `m`, `h` or `d`, like `90m`.
- `date_histogram` leaves out buckets without documents, unless it has a `"min_doc_count": 0` or `extended_bounds`. Elasticsearch leaves them out only with a `min_doc_count` above 0. `histogram` is as in Elasticsearch. Buckets without documents can only be in the order of `_key`.
- Dates in `ranges`, `extended_bounds`, `include`, `exclude` and `missing` can be [date math](#date-math).
- `order` is by `_count`, `_key`, or an aggregation inside the buckets, like `{"views": "desc"}`, `{"numbers.max": "desc"}` for `stats` and `extended_stats`, and `{"drafts>views": "desc"}` for one inside a `filter` or `missing`. A list like `[{"_count": "desc"}, {"_key": "desc"}]` orders by several. Equal buckets are in the order of their keys.
- `include` and `exclude` are lists of values, or for a `keyword` field a [regular expression](https://www.elastic.co/docs/reference/query-languages/query-dsl/regexp-syntax) that a whole key matches.
- `missing` is the value of documents without one. The metrics take it too, except on a field that no index maps.
- `percentiles` keeps the values of all documents in memory until it is done, so it needs 8 bytes or more for each. `tdigest` is accepted and has no effect.
- Not supported: `min_doc_count` of 0 and partitions in `terms`, an `order` by percentiles, variance or deviation, `hard_bounds`, `format` of numbers and `hdr`.
- Aggregations cover the documents the query matches. `"size": 0` returns the aggregations without hits.
- `terms`, `histogram`, `date_histogram`, `range`, `date_range`, `filter`, `filters` and `missing` take `aggs` of their own, which cover the documents of each bucket. See [Aggregations inside buckets](#aggregations-inside-buckets).
- Other aggregation types and parameters fail with `400`, for example `top_hits`, `composite`, `global`, `script` and `meta`.
- An aggregation that answers with more than 65536 buckets fails with `400 too_many_buckets_exception`.
- A `date_nanos` is aggregated by the millisecond.
- An aggregation on a `text` field fails with `400 illegal_argument_exception`. Use its `keyword` subfield.
- An aggregation on a field that is not in the mapping finds no values, and `missing` counts every document. If no index has the field, `range`, `date_range` and `extended_bounds` fail with `400`, and so does a `missing` parameter that isn't a number, except in `terms`, `value_count` and `cardinality`.

#### Aggregations inside buckets

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{
  "size": 0,
  "aggs": {
    "tags": {
      "terms": {"field": "tag"},
      "aggs": {"views": {"sum": {"field": "views"}}}
    }
  }
}'
```

```json
"aggregations": {
  "tags": {
    "doc_count_error_upper_bound": 0,
    "sum_other_doc_count": 0,
    "buckets": [
      {"key": "search", "doc_count": 2, "views": {"value": 380.0}},
      {"key": "db", "doc_count": 1, "views": {"value": 120.0}}
    ]
  }
}
```

- `size`, the order and `sum_other_doc_count` of a `terms` hold for each bucket around it.
- An aggregation and everything inside it read the documents once. Their memory grows with the number of different combinations of keys, also of those that `size` leaves out of the answer.
- At most 63 `terms`, `histogram` and `date_histogram` can be in one aggregation, and `filters` and ranges inside each other can have at most 1000 counts and metrics in all their buckets.

### Scroll

```bash
curl -s -u postgres: 'http://127.0.0.1:9200/articles/_search?scroll=1m&size=2' \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"tag": "search"}}}'
```

The response carries a `_scroll_id`. Post it to `/_search/scroll`, as `{"scroll_id": "..."}` in the body or `?scroll_id=` in the URL, to get the next page, and repeat until a page comes back without hits. `DELETE /_search/scroll` answers success.

- A scroll search cannot have `sort` (other than `_doc`), `aggs`, `from`, `min_score`, `explain`, `collapse` or `highlight`.
- Pages come in `_id` order, with `_score` set to `null`. With `"sort": ["_doc"]`, `sort` holds the position of the hit in the scroll.
- The scroll ID carries the query and the last `_id` returned, not a snapshot. Documents written during the scroll can appear on later pages, `hits.total` is the count from the first page, the keep-alive is not enforced and an ID can be used again.

The Python client's `helpers.scan` pages through a scroll this way.

### Several searches at once

`POST /_msearch` and `POST /<index>/_msearch` run several searches in one request. Each takes two lines, a header that names the index and the body of the search, and the last line ends with a newline.

```bash
curl -s -u postgres: http://127.0.0.1:9200/_msearch \
  -H 'Content-Type: application/x-ndjson' --data-binary '{"index": "articles"}
{"query": {"match": {"title": "search"}}, "size": 1}
{"index": "nosuch"}
{}
'
```

`responses` holds the answers in the order of the searches, each with its `status`. One that fails has an `error` and leaves the others alone. A body that is wrong for every index, such as one with an unknown key or a negative `size`, fails the whole request with `400`, as in Elasticsearch.

- An empty header, `{}` or an empty line, takes the index of the URL.
- `index` takes everything the [path of a search](#searching-several-indices) does, as a string or an array, and `{}` without an index in the URL searches every index. `ignore_unavailable`, `allow_no_indices` and `expand_wildcards` work in the header too, and in the URL for every header without them.
- Another header key fails the whole request with `400` if it is unknown or would change the result, such as `routing`.
- The searches run one after another.

## Visibility

Every read sees a document as soon as its write returns: `GET /<index>/_doc/<id>`, `_source`, `_mget` and searches, full-text ones included, with their counts and aggregations.

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles/_doc/4 \
  -H 'Content-Type: application/json' -d '{"title": "Vector search basics", "tag": "search", "views": 5}'

curl -s -u postgres: http://127.0.0.1:9200/articles/_count \
  -H 'Content-Type: application/json' -d '{"query": {"match": {"title": "vector"}}}'
# {"count":1,...}
```

## Using a client library

Point an Elasticsearch client at the listener and give it role credentials. This example uses the official Python client (`pip install elasticsearch==9.6.2`):

```python
from elasticsearch import Elasticsearch, helpers

es = Elasticsearch("http://127.0.0.1:9200", basic_auth=("postgres", ""))

helpers.bulk(es, [
    {"_index": "articles", "_id": "5",
     "_source": {"title": "Faceted search with SQL", "tag": "search", "views": 42}},
], refresh=True)

resp = es.search(index="articles", query={"match": {"title": "search"}}, size=3)
for hit in resp["hits"]["hits"]:
    print(hit["_id"], hit["_score"], hit["_source"]["title"])
```

```text
4 0.14807166159152985 Vector search basics
2 0.1333625465631485 Search with BM25 ranking
5 0.1333625465631485 Faceted search with SQL
```

The client's `helpers.bulk` and `helpers.parallel_bulk` post to `/_bulk` with `_index` on every action line. To delete a document, pass `{"_op_type": "delete", "_index": "articles", "_id": "5"}`. The helpers raise `BulkIndexError` by default for item failures, including a missing ID.

## Cluster endpoints

Tools that check a cluster before they start get fixed answers:

| Request | Answer |
|---|---|
| `GET /_cluster/health`, `GET /_cluster/health/<index>` | status `green` with one node |
| `GET /_nodes/stats` | one node with empty statistics |
| `GET /_stats`, `GET /<index>/_stats` | no merges in progress |
| `POST /_forcemerge`, `POST /<index>/_forcemerge` | success, without doing anything |
| `GET /_cluster/settings`, `PUT /_cluster/settings` | empty settings; a `PUT` is acknowledged and stores nothing |

None of them reflects the real state of the server.

## What is not supported

- Scripted updates and conditional writes.
- Changing the type of a field.
- Searching in objects and arrays, `nested` fields, other field types, language analyzers and subfields other than `keyword` and `wildcard`.
- Aliases with routing, scrolls over several indices, index templates and `_analyze`.
- Query clauses or parameters beyond the ones listed above.
- `suggest`, `rescore` and other search body keys beyond the ones listed above.
- Other aggregation types.

## Errors

Errors use the Elasticsearch envelope:

```json
{"error":{"type":"index_not_found_exception","reason":"no such index [nosuch]"},"status":404}
```

| Status | `type` | Cause |
|---|---|---|
| 400 | `parsing_exception` | the body is not a JSON object, a `term` or `range` number is malformed, or a `_count` body has keys other than `query` |
| 400 | `illegal_argument_exception` | an unsupported clause, parameter, aggregation or bulk action; an invalid `size`, `from` or document ID |
| 400 | `mapper_parsing_exception` | an invalid mapping |
| 400 | `document_parsing_exception` | a document or value that does not parse |
| 400 | `strict_dynamic_mapping_exception` | a document has a field that is not in the mapping of an index with `dynamic` set to `"strict"` |
| 400 | `action_request_validation_exception` | a delete action without an ID; a conditional write |
| 400 | `invalid_index_name_exception` | an index name outside the naming rules, or the name of an alias |
| 400 | `invalid_alias_name_exception` | an alias name outside the naming rules, or the name of an index |
| 400 | `x_content_parse_exception` | a malformed alias request |
| 400 | `resource_already_exists_exception` | the index already exists |
| 400 | `query_shard_exception` | a sort on a field that is not in the mapping; text in a query that is no number or boolean where the field is one |
| 403 | `security_exception` | the role lacks a [privilege](#privileges) the request needs |
| 404 | `index_not_found_exception` | the index does not exist, or it is not an alias and the write has `require_alias` |
| 404 | `aliases_not_found_exception` | an alias to remove does not exist |
| 404 | `resource_not_found_exception` | `_source/<id>` for a missing document |
| 404 | `document_missing_exception` | an update for a missing document without an upsert |
| 404 | `search_context_missing_exception` | a scroll ID that does not decode, or asks for more hits than the index returns at once |
| 409 | `version_conflict_engine_exception` | a create-only write uses an existing ID |
| 429 | `es_rejected_execution_exception` | the role or the listener's database has reached its `CONNECTION LIMIT`; other writers kept changing the same documents or the mapping; an SQL transaction that drops the index stayed open for 10 seconds |
| 500 | `exception` | any other failure |

A few answers have no envelope:

- `401` with `{"error":"unauthorized"}` for missing or wrong credentials, and for a role that doesn't exist or has `NOLOGIN`
- `404` with `{"error":"not_found"}` for a path the API does not serve
- `413` for a body over 100 MiB
- `404` with `"found": false` for a missing document on `GET /<index>/_doc/<id>`, as in Elasticsearch
