# Elasticsearch compatibility design and delivery plan

## Goal

An existing Python feeder should be able to use the documented Elasticsearch API on SereneDB with the same requests, observable write results and searchable data. The acceptance scenario creates only `subjects`, writes `comments`, `tickets` and `virtual_groups` without creating them first, and sends single-line deletes via `parallel_bulk`. It also checks index existence and creates indices on connections that may omit credentials. Test this workflow using synthetic data. Do not promise full Elasticsearch compatibility from a successful feeder run.

The pinned reference is Elasticsearch 9.6.0 with elasticsearch-py 9.6.2. Use real Elasticsearch output as the contract. Verify the supported release again before an upgrade and update the image, YAML revision, checksums and client in a separate change. Use Elastic's API specification to enumerate paths and parameters and OpenSearch examples to find cases. A route match or a generated schema alone cannot certify behavior.

## Order and ownership

Review and land one focused PR at a time. Leave merges to the maintainer. The only active product change is #3951. Keep #4025 separate so it can check any candidate binary. The later drafts predate the fast path in the current #3951. The merge base of #3952 and the current #3951 is `507c241934`. Port the intended behavior onto the accepted parent after each merge. Blindly applying the old handlers would undo subsequent tuning.

| Stage | Branch and pinned revision | Acceptance conditions |
|---|---|---|
| [#3950](https://github.com/serenedb/serenedb/pull/3950) merged | `gnusi/es-client-9` at `d90d3a2d98`, squash `ae4ab7f2b0` | Official client handshake, index lifecycle, helper ingestion, search and readback. |
| [#3951](https://github.com/serenedb/serenedb/pull/3951) active | `gnusi/es-doc-writes`, measured production code `b1fa3db5d0` | Ordered mixed bulk and single writes, per-item errors and rollback safety. Resolve observed performance risks before recommending merge. |
| [#4025](https://github.com/serenedb/serenedb/pull/4025) independent | `gnusi/es-regress` at `3e008495ba` | Authenticated reference node, identical inputs, comparison records, visible known differences and failure on new discrepancies. Review changes in behavior individually. |
| [#3952](https://github.com/serenedb/serenedb/pull/3952) queued | `gnusi/es-dynamic-mapping` at `546539e3ec` | Missing-index creation and scalar fields only. Check concurrent first writers, type conflicts, nulls, recovery, privilege checks and query results. |
| [#3953](https://github.com/serenedb/serenedb/pull/3953) queued | `gnusi/es-feeder-auth` at `cffd0e4f9a` | Opt-in restricted listener configuration, least privilege and tests on reused connections. Preserve authentication defaults. |
| [#3955](https://github.com/serenedb/serenedb/pull/3955) queued | `gnusi/es-updates` at `04e7f75994` | Partial updates and upserts in single and mixed writes. Cover concurrent writers, no-ops, missing documents, nested source merges and conflicts. |

## Write contract for #3951

* Preserve the cost of the tuned single-index insert. Keep parallel work claiming, ownership of the input buffer, ordered error selection, and bounded response writes. Avoid copying HTTP bodies into a SQL value. Prepared SQL must retain its own input across executions. Preserve the bind-time and execution-time empty-input checks.
* Accept both bulk URLs and both verbs. A delete consumes one metadata line. Index and create consume a source line too. Validate metadata before committing any action. Malformed batches must leave no committed prefix. A document-level failure must not discard unrelated valid items.
* Return one result per input action in the original order. Never reorder writes to the same index and ID. Check duplicate create, replacement, delete of a missing document, delete followed by create, long escaped keys, and mixed explicit and generated IDs. A missing delete has item status 404 and result `not_found` without making the bulk request fail.
* Preserve stable ID storage through asynchronous writes and response generation. IDs generated in a new execution must be distinct, 20 URL-safe characters. Test whitespace, CRLF, escaped keys, non-ASCII, invalid bytes and changing JSON structures. Reusing an action must never bypass validation of a changed field.
* Check the fast response's Content-Length and the grouped response's HTTP chunks through the terminating zero. Read back the stored sources and counts. Exercise both sides of the 32-ID delete threshold, 2,048-row boundaries and a large valid prefix followed by an error.
* Keep storage-level uniqueness checks correct for overlapping ranges, duplicate input, masked rows and concurrent commits. A change to shared storage needs SQL tests independently of ES.

Read the entry points in [handlers.cpp](https://github.com/serenedb/serenedb/blob/b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834/server/network/http/es/handlers.cpp) and [es.cpp](https://github.com/serenedb/serenedb/blob/b1fa3db5d0762b0b02a22e4ece83e4c32ae3b834/server/connector/functions/es.cpp) with their callers. For uniqueness work also read `server/search/table_keys.cpp`, `server/search/writes.cpp` and the SQL key range tests. Preserve the tuned synchronization unless a measured improvement has equivalent concurrency coverage.

## First work on a quiet machine

1. Read `00-START-HERE.md`, fetch both current review heads, check open review threads and compare against the pinned revisions. Use a disposable worktree and a new measurements directory. The old host's idle queue was stopped for the handoff. No timing job is waiting there.
2. Run the preflight and the original matrix before changing production code. Keep one machine, input, CPU placement, build configuration, default compaction and client count per comparison. Use fresh databases. Never combine the original host's partial samples with a new run. Do not run builds or the compatibility suite during measurements.
3. Investigate the two negative small-batch medians, the 16,000-document p99 increase and the large generated-ID variance. Compare absolute user cycles and instructions per document with concurrent call stacks, segment counts and scheduler wait. Both builds compact data. A change in segment count alone does not establish a cause. Check whether each hot function is actually reached.
4. Isolate one change at a time. Compare the worker and request ID variants separately. Evaluate the pending-ID variant separately on deletes, replacement, partial conflicts and ordinary inserts. Check memory lifetimes, extra hashing of generated IDs, allocation growth of per-group vectors, retry buffer retention and empty-set costs. Avoid adding work to ordinary inserts. The experiments are alternatives for evaluation. None is approved for the PR.
5. For a candidate with a credible mechanism, run the focused microbenchmarks at one and eight threads, then paired HTTP and concurrent profiles. Repeat affected tests on the exact candidate. Compare the final patch with both the immediate parent and the tuned base on the same host. Disclose all workloads, sample counts, median paired deltas, ranges, wins, pooled p99, CPU counters and load. A gain in one case cannot cancel a slowdown in another. Investigate inconsistent results before making a claim.
6. Keep the smallest supported change. Run the relevant driver, SQL, concurrency and compatibility checks plus pre-commit. Update user-facing docs for behavior changes. Push only the reviewed change to the matching PR branch and put the measurement details in its description. Leave unexplained regressions open and keep the PR in draft. Do not merge the handoff branch into a product branch.

## Later behavior and boundaries

* The scalar mapping draft should infer from the first non-null value. Test integers as long, fractional numbers as float, booleans, qualifying dates, and text with a keyword subfield. Keep existing mappings stable and preserve original source. Check disabled and strict policies. **Dynamic JSON indexing, including general object and array inference, is a separate project.** Do not add it here.
* Authentication is a deployment decision. Verify every verb with the actual client identity. A PostgreSQL trust setting alone cannot choose an HTTP identity. Keep any anonymous role explicitly scoped to a dedicated listener and a narrow host rule. Invalid credentials must fail. Exercise revocation and ownership boundaries. Host resource limits and deployment cost are separate rollout checks.
* Keep version tracking, conditional requests, scripted updates, pipelines, routing, data streams and full dynamic templates visible as gaps. Prioritize cases that store data after Elasticsearch rejects the request. Reproduce each discrepancy against both endpoints and agree on scope before starting another API change. Never rewrite a failing baseline merely to get a green result.
