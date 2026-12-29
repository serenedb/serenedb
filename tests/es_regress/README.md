# Elasticsearch compatibility

The `es-regress` suite sends the same requests to a fresh Elasticsearch 9.6.0 node
and a fresh serened and compares the answers step by step. It has three units:

| Unit | Covers | Our cases |
|---|---|---|
| `es-regress:bulk` | bulk writes | [feeder](feeder.yml), [spec](spec.yml) |
| `es-regress:indices` | index creation, mappings, settings, aliases, `_cat/indices` | [schema](schema.yml), [aliases](aliases.yml) |
| `es-regress:search` | search, count, get, multi-get, multi-search, reads of several indices, URL parameters | [query](query.yml), [read](read.yml), [parameters](parameters.yml) |

Each unit also runs the
[upstream tests](https://github.com/elastic/elasticsearch/tree/652adcbb4f0ec11fa3948fb0a1a1192149dcc5cf/rest-api-spec/src/yamlRestTest/resources/rest-api-spec/test)
its `.sha256` file lists. [skips.txt](skips.txt) names the upstream sections that
don't run, with the reason. Our cases are in the upstream format, with two more
commands: `parallel_bulk` calls the Python client's helper, and `request` sends a
`method` and `path` with any URL parameters, also ones the client refuses. The
reference must pass every assertion.

The bulk [specification cases](spec.yml) cover the bulk methods, paths and selected
query parameters in [Elastic's 9.6 specification](https://github.com/elastic/elasticsearch-specification/blob/77dcdc72e12598512cc23603abdd2b26259b9076/output/openapi/elasticsearch-openapi.json).
They extend the [OpenSearch missing-delete example](https://github.com/opensearch-project/opensearch-api-specification/blob/99746bb7a192b7e96b1dbf988eb745d7cb5cb419/tests/default/_core/bulk.yaml)
to both URLs and check the remaining documents. A rejected write must leave no
document behind.

## Run

Install Docker and the [Python driver dependencies](../drivers/python/requirements.txt).
The first run needs access to the Elastic container registry and GitHub. Keep the
cached inputs under `~/.cache/serenedb/es-regress/` to run offline.

```bash
scripts/ci/test.py --build-dir build_clangd --suite es-regress
scripts/ci/test.py --build-dir build_clangd --suite es-regress --test es-regress:search
```

Use `--es-regress` to add the suite to another run. In CI, see
[the opt-in triggers](../../.claude/rules/ci.md).

## Read the result

`out/test/es-regress/<unit>/summary.txt` lists each section and step. Each step has
a JSON file with both responses and the differences. A step is one REST operation
or one call of the helper, which can send several requests. A missing variable
blocks a dependent step and counts against the pass rate.

A functional match requires the YAML assertions, the HTTP status and the whole
answer to agree: hits and their order, sort values, `_source`, totals, aggregations,
mappings, settings, aliases, action order, item results and error types. The helper
is compared by the ordered results it yields. These may differ:

- Generated IDs, which must preserve distinctness.
- The order of hits with the same score, when the search doesn't sort.
- Scroll and point-in-time IDs, index UUIDs, creation dates, sizes on disk and the
  version an index was created with.
- Error messages, except where a test specifies them.
- Everything in a successful `indices.stats` answer, and everything but `status` in
  a successful `cluster.health` answer.

A strict match also requires matching versions, refresh flags and scores, to four
digits. Sequence numbers, primary terms, timing, shard counts, scroll IDs and
point-in-time IDs may vary. Their presence and types must agree, and an ID must not
be empty. Failed shard counts must agree. A section passes only when every step
matches strictly.

## Keep known differences from growing

`failing/<unit>.txt` names the file, section, step and API of each known difference.
Section and step numbers start at one, and the steps of a file's `setup` count.
Assertion zero checks the expected HTTP outcome. `NEW` and `CHANGED` differences,
missing steps, unsupported commands, failed reference assertions, authentication
failures, server errors, crashes and timeouts fail the run. `FIXED` steps pass.
Review the differences before updating the baseline.

```bash
scripts/ci/test.py --build-dir build_clangd --suite es-regress --override
```

Remove fixed differences. Record a new or changed difference only for an
intentional change and explain it in the PR.

For an Elasticsearch upgrade, update the image version, the upstream revision and
the checksums together, review `skips.txt`, verify the reference and review every
baseline change.
