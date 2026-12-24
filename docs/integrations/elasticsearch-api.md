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

Every index is an ordinary table, so the same documents are queryable with SQL, and SQL remains the full interface to them. Use this API to keep existing Elasticsearch code working and SQL for everything it does not cover. To port the queries themselves, see [Migrating from Elasticsearch](../get-started/migration/elasticsearch.md).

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

Every request needs credentials, from the local machine too. A request without them or with wrong ones gets `401` with a `WWW-Authenticate: Basic` challenge, and a `Bearer` one too where an `oauth` or `jwt` rule applies.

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

## Privileges

An index is a table in the `es` schema (see [Indices in SQL](#indices-in-sql)), so a request needs the [privileges](../operate/security/privileges.md) its role would need in SQL:

| Request | Privilege |
|---|---|
| `PUT /<index>`, or the first write to a missing index | `CREATE` on the `es` schema, or on the database while `es` does not exist |
| `PUT /<index>/_mapping`, or a write that adds a field to the mapping | ownership of the index's table |
| creating documents | `INSERT` on the index's table |
| replacing documents | `INSERT`, `UPDATE` and `SELECT` on the index's table |
| partial updates and upserts | `SELECT` on `_id` and `_source` to read a document, plus replacement privileges to write it |
| deleting documents | `DELETE` and `SELECT` on the index's table |
| reading documents, searching | `SELECT` on the index's table |
| `GET /<index>`, `HEAD /<index>`, `GET /<index>/_mapping` | any privilege on the index's table |
| `POST /<index>/_refresh` | `MAINTAIN` on the index's table |
| `DELETE /<index>` | ownership of the index's table |

Every request on an existing index also needs `USAGE` on the `es` schema. The role that creates an index owns its table, and the `es` schema when the request creates it; the role's `ALTER DEFAULT PRIVILEGES` apply to both, as they do to `CREATE TABLE` and `CREATE SCHEMA`.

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
| `keyword` | `text` | matched as an exact value |
| `long` | `bigint` | |
| `integer` | `integer` | |
| `double` | `double precision` | |
| `float` | `real` | |
| `boolean` | `boolean` | |
| `date` | `timestamp without time zone` | stored in UTC |

- Any other type fails with `400 mapper_parsing_exception` and `No handler for type [...]`. That includes `nested`.
- An `object` can only be declared with `"enabled": false`, see [Objects and arrays](#objects-and-arrays). A field with `properties` of its own is rejected.
- A field name cannot contain `.` and cannot be the name of a metadata field, such as `_id` or `_index`.
- A `text` or `keyword` field can have subfields of the type `keyword`, see [Subfields](#subfields). A subfield of another type, one under a field of another type and any parameter of a subfield other than `ignore_above` fail with `400 mapper_parsing_exception`.
- `ignore_above` on a `keyword` field makes longer values count as missing in queries, sorts and aggregations.
- `numeric_detection` and `dynamic_date_formats` fail with `400 mapper_parsing_exception`, unless they ask for the default behavior.
- Parameters that would change what a search finds fail with `400 mapper_parsing_exception`: `copy_to`, `normalizer`, `null_value`, and an analyzer that is not [supported](#text-analysis). The others that Elasticsearch has for the type, such as `index` or `norms`, are accepted and ignored. A parameter Elasticsearch doesn't have for the type fails too.
- `_routing` with `required`, `_source` with `enabled: false`, `includes` or `excludes`, and `runtime` fields fail with `400 mapper_parsing_exception`. `_meta` is kept and returned.
- `settings` are accepted and ignored if they don't change what is stored, found or allowed. A setting that does, such as `index.blocks.write`, fails with `400 illegal_argument_exception`, and so do an unknown setting and a malformed value.
- A field that appears twice in a document fails the document with `400 document_parsing_exception`. Inside objects, in fields that are not mapped, and where the first value is `null`, the second one is not noticed.
- A `PUT` without a body creates an index with no fields.
- An index name uses lowercase letters, digits, `-`, `_`, `+` and `.`, is at most 255 characters long and cannot start with `-`, `_` or `+`.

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

A table that was created with SQL, or by a version without dynamic mapping, behaves as with `false`.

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

`format` on a `date` field says what its values look like. Separate several formats with `||`; they are tried in order. The default is `strict_date_optional_time||epoch_millis`. A value in another format fails the document.

- `strict_date_optional_time` and `iso8601` are ISO 8601 with at least a year: `2026`, `2026-09-01`, `2026-09-01T10:00:00.123+02:00`. The date and the time are separated by a `T`.
- `epoch_millis` and `epoch_second` are numbers, as JSON numbers or as strings.
- These names work with and without `strict_` in front: `date`, `date_hour`, `date_hour_minute`, `date_hour_minute_second`, `date_hour_minute_second_fraction`, `date_hour_minute_second_millis`, `date_time`, `date_time_no_millis`, `hour`, `hour_minute`, `hour_minute_second`, `hour_minute_second_millis`, `year`, `year_month`, `year_month_day`. So do `date_optional_time`, `strict_date_optional_time_nanos`, `basic_date`, `basic_date_time` and `basic_date_time_no_millis`.
- A pattern such as `dd/MMM/yyyy:HH:mm:ss Z` can use `yyyy`, `yy`, `y`, `uuuu`, `MMM` for English month names, `MM`, `M`, `dd`, `d`, `HH`, `H`, `mm`, `m`, `ss`, `s`, `S` to `SSSSSSSSS`, `X` to `XXX`, `x` to `xxx`, `Z`, text in single quotes and optional parts in `[` and `]`.
- Any other format, such as `week_date`, fails with `400 mapper_parsing_exception`. So does the field type `date_nanos`, because a date is stored with microseconds.

`format` in a `range` query applies to its bounds, and in a `sort` to the `sort` values of the hits.

An index created by a version without these formats, or as a table with SQL, keeps reading dates the way it did, also in fields added later:

- A field with the default format, or with the format of slash dates, also takes `2026-09-01 10:00:00`, takes both the ISO and the slash form, stores an empty string as NULL and reads every JSON number as epoch milliseconds.
- A string in a `term` or a `range` without `format` is compared as an instant: `"2026-09-01"` means midnight, not the whole day.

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

A `keyword` subfield reads the same value under another name. Dynamic mapping adds one named `keyword` to each `text` field, and a mapping can declare any number of them under `fields`:

```json
{"mappings": {"properties": {"title": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 256}}}}}}
```

Use `match` on `title` to search for words, and `term`, `range`, `sort` or an aggregation on `title.raw` to work with the whole value. `ignore_above` is a number of UTF-16 units: a longer value counts as missing in that subfield. A subfield takes no space and does not slow down writes, so one that is added later covers the documents that exist already.

```bash
curl -s -u postgres: http://127.0.0.1:9200/articles/_search \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"author.keyword": "Jane Doe"}}}'
```

### Changing a mapping

`PUT /<index>/_mapping` adds fields to an existing index, and can change `dynamic`, add subfields and change `ignore_above`:

```bash
curl -s -u postgres: -X PUT http://127.0.0.1:9200/articles/_mapping \
  -H 'Content-Type: application/json' \
  -d '{"dynamic": "strict", "properties": {"language": {"type": "keyword"}}}'
```

```json
{"acknowledged":true}
```

A field that exists keeps its type: another one fails with `400 illegal_argument_exception` and changes nothing. Documents written before a field was added have no value for it until they are written again.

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
- `search_analyzer` and `search_quote_analyzer` have to do the same as the `analyzer` of the field.
- Other analyzers, tokenizers, filters and options, such as `english` or `stop`, are not supported. An index can define them, but a field that uses one fails with `400 mapper_parsing_exception`.
- Emoji and scripts written without spaces, such as Thai, are split differently than in Elasticsearch, and a word longer than 255 characters stays in one piece.

An index created by a version that ignored accents in every `text` field keeps doing so, also in fields added later and in fields with the `standard` analyzer. So does a table you create with SQL in the `es` schema. Create a new index and write the documents again to search with accents.

### Index endpoints

| Request | Answer |
|---|---|
| `GET /<index>` | the mapping, empty `aliases` and fixed `settings` |
| `GET /<index>/_mapping` | the mapping, with properties in alphabetical order |
| `PUT /<index>/_mapping` | adds fields to the mapping |
| `HEAD /<index>` | `200` if the index exists, `404` if not |
| `DELETE /<index>` | drops the index with all its documents |
| `GET /_cat/indices` | one line per index (JSON with `?format=json`); `v` adds the column names and `h=index,docs.count` picks columns |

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
| `text`, `keyword` | strings, and numbers and booleans as their JSON text |
| `long`, `integer` | numbers and numeric strings such as `"42"` inside the type's range; a fraction is dropped, so `12.9` becomes `12` |
| `double`, `float` | numbers and numeric strings |
| `boolean` | `true`, `false`, `"true"` and `"false"` |
| `date` | what its [`format`](#date-formats) allows, converted to UTC. By default ISO 8601 strings and epoch milliseconds |

`null` leaves the column NULL, and so does an empty string for a number or a boolean.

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

Parameters that would change the result in a way this API doesn't support fail with `400` too, for example `q`, `_source_includes`, `stored_fields`, `terminate_after`, or `require_alias=true` and `require_data_stream=true` on a write. Parameters without an effect here, such as `routing`, `preference` or `wait_for_active_shards`, are accepted. `filter_path` is accepted, and the response stays complete.

## Reading documents

| Request | Answer |
|---|---|
| `GET /<index>/_doc/<id>` | the document under `_source`, with `"found": true`; a missing ID answers `404` with `"found": false` |
| `HEAD /<index>/_doc/<id>` | `200` if the document exists, `404` if not |
| `GET /<index>/_source/<id>` | the document alone; a missing ID answers `404` |
| `POST /<index>/_mget` | the documents for `{"ids": [...]}` or `{"docs": [{"_id": ...}]}`, in request order, each with its own `found`; `GET` works too |

Add `?_source=false` to `_doc` and `_mget` to leave the document out.

`_source` is the document as sent for an index or create request and the full merged document after an update. The fields `_version` and `_seq_no` are fixed at `1` and `0`. Do not use them for concurrency control.

## Indices in SQL

An index is a table in the `es` schema of the listener's database. The table has `_id` as its primary key, one column per mapped field and `_source`, which holds the full document. Fields added after the index was created come after `_source`. A `keyword` subfield has no column. The `text` fields are indexed together in an [inverted index](../search/index.md) named `<index>$text`.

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

Quote index names that contain `-`, `.` or `+`, as in `es."app-logs.v1"`. A row inserted with SQL needs the document JSON in `_source`, since that column is what the API returns as the document.

## Searching

`GET` or `POST` on `/<index>/_search` searches one index, and `/<index>/_count` counts its matches. A request searches one index. A pattern such as `art*`, or `_all`, works when it matches a single index, answers an empty result when it matches none, and fails with `400` when it matches several. A comma-separated list fails with `400`, and a path without an index with `404`.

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
    "max_score": 0.2268983,
    "hits": [
      {"_index": "articles", "_id": "2", "_score": 0.2268983,
       "_source": {"title": "Search with BM25 ranking", "tag": "search", "views": 300, "posted": "2026-09-02T11:00:00Z"}},
      {"_index": "articles", "_id": "3", "_score": 0.19128051,
       "_source": {"title": "Hybrid search in one SQL query", "tag": "search", "views": 80, "posted": "2026-09-10T09:30:00Z", "draft": true}}
    ]
  }
}
```

### Request body

| Key | Accepts |
|---|---|
| `query` | the clauses below; without it every document matches |
| `size`, `from` | integers, `10` and `0` by default; `from + size` is at most 10000 |
| `sort` | see [Sorting and paging](#sorting-and-paging) |
| `_source` | `true` or `false` |
| `aggs`, `aggregations` | see [Aggregations](#aggregations) |
| `track_total_hits` | accepted and ignored, since totals are always exact |
| `explain` | `true` or `false`; see [Explaining scores](#explaining-scores) |

Any other key fails with `400 illegal_argument_exception`, for example `highlight`, `search_after`, `fields` or `collapse`.

In the URL, `size`, `from`, `explain` and `_source` (`true` or `false`) override the body, `sort=views:desc,tag` sorts after the fields the body names, and `rest_total_hits_as_int=true` reports `hits.total` as a plain number. See [URL parameters](#url-parameters) for the rest.

`_count` accepts only `query` in its body.

### Query DSL

| Clause | Form | Matches |
|---|---|---|
| `match_all` | `{}` | every document |
| `match` | `{"<field>": "text"}` or `{"<field>": {"query": "text", "operator": "and"}}` | on a `text` field, documents with any term of the analyzed text, or with all of them for `"operator": "and"`; on other fields, the exact value |
| `match_phrase` | `{"<field>": "text"}` or `{"<field>": {"query": "text"}}` | on a `text` field, the terms adjacent and in order; on other fields, the exact value |
| `term` | `{"<field>": value}` or `{"<field>": {"value": value}}` | the exact value; on a `text` field the value is analyzed first, so `"Quick"` finds `quick` |
| `range` | `{"<field>": {"gte": a, "lt": b}}` with any of `gt`, `gte`, `lt` and `lte` | values inside the bounds |
| `bool` | `must`, `filter`, `must_not`, `should` and `minimum_should_match` | see [Bool queries](#bool-queries) |

A `match`, `match_phrase` or `term` on a `text` field is a full-text clause. The rest of this page uses that name.

- A clause names one field. A field that is not in the mapping matches nothing.
- `match` and `match_phrase` take a string. Use `term` or `range` for numbers.
- On a `text` or `keyword` field, a number or boolean in `term` or `range` is compared as its JSON text, so `{"term": {"code": 42}}` matches `"42"` and not `"042"`.
- Malformed numeric values in `term` or `range` fail with `400 parsing_exception` for both `_search` and `_count`.
- `range` bounds on a `date` field are strings in the `format` of the query or else of the field, like `"2026-09-02"` or `"2026-09-02T10:30:00Z"`, or epoch milliseconds as a JSON number. A bound without a time stands for the whole day, one without seconds for the whole minute. Date math such as `now-30d` fails with `400`.
- Other clause types fail with `400` and `query type [...] is not supported yet`, for example `terms`, `prefix`, `wildcard`, `fuzzy`, `exists`, `ids`, `multi_match`, `query_string` and `nested`. Parameters beyond the ones in the table fail the same way, for example `boost`, `fuzziness`, `slop` and `format`.

### Bool queries

- `must` and `filter` both require all their clauses, and a full-text clause scores in either of them.
- `must_not` excludes the documents that match any of its clauses.
- Without `must` or `filter`, at least one `should` clause has to match.
- With `must` or `filter`, `should` clauses are ignored: they neither filter nor add to the score. Set `minimum_should_match` to `1` to require one of them.
- `minimum_should_match` accepts only the integers `0` and `1`.
- A `should` group cannot mix full-text clauses with other clauses.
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
{...,"hits":{"total":{"value":1,"relation":"eq"},"max_score":0.22689829766750336,"hits":[{"_index":"articles","_id":"2","_score":0.22689829766750336}]}}
```

### Scores

- A query with a full-text clause and no `sort` is ranked by [BM25](../search/relevance.md): hits come in score order, `_score` is the BM25 score and `max_score` the highest one.
- Without a full-text clause, every hit scores `1.0`.
- With a `sort`, `_score` and `max_score` are `null`.

### Explaining scores

With `"explain": true`, each hit carries an `_explanation`: how its BM25 score was computed, clause by clause, in Elasticsearch's layout of `value`, `description` and `details`, as [`ts_explain_json`](../reference/sql/functions/search/scoring.md#ts_explain) returns it. Its `value` equals the hit's `_score`. A query without a full-text clause explains the constant `1.0`, and a query with a `sort` still explains the BM25 score its hits would have. A scroll search cannot have `explain`.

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

- `sort` takes a field name (ascending), `{"<field>": "desc"}`, `{"<field>": {"order": "desc"}}` or an array of these. `_doc` entries are accepted and skipped. In a full-text query, `_score` works on its own and in descending order; together with a field, or ascending, it fails with `400`.
- Documents without a value sort last in both directions.
- Each hit carries its `sort` values, with dates as epoch milliseconds.
- Sorting by a `text` field fails with `400 illegal_argument_exception`. Sort by its `keyword` subfield.
- Sorting by a field that is not in the mapping fails with `400 query_shard_exception`. Other sort parameters, such as `missing`, fail with `400`.
- `from` and `size` reach at most 10000 hits deep. Use a [scroll](#scroll) to read further.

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
| `terms` | `field`, `size` (10 by default, at most 10000) | `buckets` with the largest `doc_count` first; `sum_other_doc_count` counts the rest |
| `date_histogram` | `field`, `calendar_interval` | `buckets` with `key` in epoch milliseconds and `key_as_string` |
| `min`, `max` | `field` | `value`, with dates as epoch milliseconds |
| `avg`, `sum` | `field` | `value` |
| `value_count` | `field` | `value`, the number of documents with a value |
| `cardinality` | `field` | `value`, an approximate number of distinct values |

- `calendar_interval` is one of `minute`, `hour`, `day`, `week`, `month`, `quarter` or `year`, or the short forms `1m`, `1h`, `1d`, `1w`, `1M`, `1q` or `1y`. Weeks start on Monday, and buckets without documents are left out.
- Aggregations cover the documents the query matches. `"size": 0` returns the aggregations without hits.
- Sub-aggregations fail with `400`, and so do other aggregation types and parameters, for example `histogram`, `percentiles`, `order`, `missing` and `fixed_interval`.
- An aggregation on a `text` field fails with `400 illegal_argument_exception`. Use its `keyword` subfield.
- An aggregation on a field that is not in the mapping fails with `400 query_shard_exception`.

### Scroll

```bash
curl -s -u postgres: 'http://127.0.0.1:9200/articles/_search?scroll=1m&size=2' \
  -H 'Content-Type: application/json' -d '{"query": {"term": {"tag": "search"}}}'
```

The response carries a `_scroll_id`. Post it to `/_search/scroll`, as `{"scroll_id": "..."}` in the body or `?scroll_id=` in the URL, to get the next page, and repeat until a page comes back without hits. `DELETE /_search/scroll` answers success.

- A scroll search cannot have `sort` (other than `_doc`), `aggs`, `from` or `explain`.
- Pages come in `_id` order, with `_score` set to `null`.
- The scroll ID carries the query and the last `_id` returned, not a snapshot. Documents written during the scroll can appear on later pages, `hits.total` is the count from the first page, the keep-alive is not enforced and an ID can be used again.

The Python client's `helpers.scan` pages through a scroll this way.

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

- Scripted updates, `_update_by_query`, `_delete_by_query` and conditional writes.
- Changing the type of a field.
- Searching in objects and arrays, `nested` fields, other field types, language analyzers and subfields other than `keyword`.
- Searches across several indices, index patterns, aliases, index templates, `_msearch` and `_analyze`.
- The `q` URL parameter, and query clauses or parameters beyond the ones listed above.
- `highlight`, `search_after`, `fields`, `collapse` and other search body keys beyond the ones listed above.
- Sub-aggregations and other aggregation types.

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
| 400 | `invalid_index_name_exception` | an index name outside the naming rules |
| 400 | `resource_already_exists_exception` | the index already exists |
| 400 | `query_shard_exception` | a sort or aggregation on a field that is not in the mapping |
| 403 | `security_exception` | the role lacks a [privilege](#privileges) the request needs |
| 404 | `index_not_found_exception` | the index does not exist |
| 404 | `resource_not_found_exception` | `_source/<id>` for a missing document |
| 404 | `document_missing_exception` | an update for a missing document without an upsert |
| 404 | `search_context_missing_exception` | a scroll ID that does not decode |
| 409 | `version_conflict_engine_exception` | a create-only write uses an existing ID |
| 429 | `es_rejected_execution_exception` | the role or the listener's database has reached its `CONNECTION LIMIT`; other writers kept changing the same documents or the mapping |
| 500 | `exception` | any other failure |

A few answers have no envelope:

- `401` with `{"error":"unauthorized"}` for missing or wrong credentials, and for a role that doesn't exist or has `NOLOGIN`
- `404` with `{"error":"not_found"}` for a path the API does not serve
- `413` for a body over 100 MiB
- `404` with `"found": false` for a missing document on `GET /<index>/_doc/<id>`, as in Elasticsearch
