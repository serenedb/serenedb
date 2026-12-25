# Elasticsearch bulk compatibility

`es-regress:bulk` checks the same requests on a fresh Elasticsearch 9.6.0 node and
a fresh serened. The reference must pass every assertion in the
[upstream bulk tests](https://github.com/elastic/elasticsearch/tree/652adcbb4f0ec11fa3948fb0a1a1192149dcc5cf/rest-api-spec/src/yamlRestTest/resources/rest-api-spec/test/bulk)
and [feeder cases](feeder.yml). The latter cover explicit mappings, mixed writes,
deletes through the Python client's `parallel_bulk` and partial failure.

The [specification cases](spec.yml) cover the bulk methods, paths and selected
query parameters in [Elastic's 9.6 specification](https://github.com/elastic/elasticsearch-specification/blob/77dcdc72e12598512cc23603abdd2b26259b9076/output/openapi/elasticsearch-openapi.json).
They extend the [OpenSearch missing-delete example](https://github.com/opensearch-project/opensearch-api-specification/blob/99746bb7a192b7e96b1dbf988eb745d7cb5cb419/tests/default/_core/bulk.yaml)
to both URLs and check the remaining documents. Elasticsearch is the sole
reference for all three groups. A rejected write must leave no document behind.

## Run

Install Docker and the [Python driver dependencies](../drivers/python/requirements.txt).
The first run needs access to the Elastic container registry and GitHub. Keep the
cached inputs under `~/.cache/serenedb/es-regress/` to run offline.

```bash
scripts/ci/test.py --build-dir build_clangd --suite es-regress
```

Use `--es-regress` to add this unit to another run. In CI, see
[the opt-in triggers](../../.claude/rules/ci.md).

## Read the result

`out/test/es-regress/summary.txt` lists each section and step. Each step has a
JSON file with both responses and the differences. A step is one REST operation
or one call of the helper, which can send several requests. A missing variable
blocks a dependent step and counts against the pass rate.

A functional match requires the YAML assertions, HTTP status, action order,
item statuses, error types, results, index names, explicit IDs, counts and
readback to agree. The helper is compared by the ordered results it yields.
Generated IDs may differ but must preserve distinctness. Error messages must
agree where the test specifies them.

A strict match also requires matching versions and refresh flags. Sequence
numbers, primary terms, timing and shard counts may vary. Their presence and
numeric types must agree. Failed shard counts must agree. A section passes only
when every step matches strictly.

## Keep known differences from growing

[The baseline](failing.txt) names the file, section, step and API. Section and
step numbers start at one. Assertion zero checks the expected HTTP outcome.
`NEW` and `CHANGED` differences, missing steps, unsupported commands, failed
reference assertions, authentication failures, server errors, crashes and
timeouts fail the run. `FIXED` steps pass. Review the differences before
updating the baseline.

```bash
scripts/ci/test.py --build-dir build_clangd --suite es-regress --override
```

Remove fixed differences. Record a new or changed difference only for an
intentional change and explain it in the PR.

For an Elasticsearch upgrade, update the image version, upstream revision and
[checksums](bulk.sha256) for all bulk YAML files together. Check the upstream
section count, verify the reference and review every baseline change.
