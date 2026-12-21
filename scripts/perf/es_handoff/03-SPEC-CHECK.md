# Bulk REST specification check

The [Elastic 9.6 OpenAPI file](https://github.com/elastic/elasticsearch-specification/blob/77dcdc72e12598512cc23603abdd2b26259b9076/output/openapi/elasticsearch-openapi.json) lists 877 documented method and path pairs. All 49 registered in [SereneDB b1fa3db5d0](https://github.com/serenedb/serenedb/blob/b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834/server/network/http/es/api.cpp) have matching method and path templates. This measures registration only. Parameter names inside paths are normalized. The count excludes implicit methods and unlisted paths. See [the full route comparison](routes.csv).

The 21 upstream bulk scenarios and four feeder scenarios in version 305d0df601 of [the compatibility suite](https://github.com/serenedb/serenedb/pull/4025) exercised four of the twelve operation-specific query parameters in bulk commands. The four were `refresh`, `require_alias`, `_source` and `_source_includes`. Metadata inside an action is distinct from a request parameter.

## Observations against a live server

These are [13 paired calls](comparison.json) with an existing mapped index. The reference was authenticated Elasticsearch 9.6.0 at 652adcbb4f0e and the second server was the #3951 perf build with the b1fa3db5d0 changes. The test for deleting an absent ID comes from the [OpenSearch bulk example](https://github.com/opensearch-project/opensearch-api-specification/blob/99746bb7a192b7e96b1dbf988eb745d7cb5cb419/tests/default/_core/bulk.yaml). All four Elasticsearch method and path variants returned HTTP 200, `errors=false` and item 404 `not_found` on both servers.

| Parameter | Elasticsearch | SereneDB |
|---|---|---|
| `refresh=invalid` | HTTP 400 | Created |
| `timeout=invalid` | HTTP 400 | Created |
| `wait_for_active_shards=invalid` | HTTP 400 | Created |
| `pipeline=absent` | HTTP 200, item 400 | Created |
| `require_data_stream=true` | HTTP 200, item 404 | Created |
| `list_executed_pipelines=true` | Created, returned an empty list | Created, omitted the list |
| `routing=book`, `include_source_on_error=false`, `_source_excludes=size` | Created | Created |

A shared success code alone does not establish that the option took effect.

## Schema validation

Using openapi-schema-validator 0.9.0 with the generated OpenAPI 3.0.3 bulk 200 response schema, all 32 successful Elasticsearch responses and all 14 successful SereneDB responses in the original comparison failed schema validation. Every response includes a string ID that matches both string and nullable string alternatives of `oneOf`. The 32 corresponding requests, decoded as an array of action and document objects, also failed the request schema. The [native schema](https://github.com/elastic/elasticsearch-specification/blob/77dcdc72e12598512cc23603abdd2b26259b9076/output/schema/schema.json) identifies NDJSON as the input type. For validation, use pinned routes and parameters to generate tests and a live Elasticsearch node for expected behaviour.
