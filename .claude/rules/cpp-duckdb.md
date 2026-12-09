---
paths:
  - "iresearch/**"
---

# The code from DuckDB

DuckDB and its extensions, moved into `iresearch/` and patched heavily: every directory there but IResearch's `analysis`, `index`, `search`, `store` and `utils`, and part of `formats` and `parser`, which hold both. Write it like our code ([cpp-serenedb.md](cpp-serenedb.md)), using DuckDB's own types where its APIs take them, and know what we changed:

- `unordered_map`/`unordered_set` are `absl::node_hash_map`/`node_hash_set`, and so is everything built on them (`case_insensitive_map_t`, ...): look up with the `string_view` you have, never a temporary string.
- `duckdb::mutex` is `absl::Mutex`: wait with `Await`/`LockWhen`, never a condition variable or a yield loop.
- A race only TSan can see uses `StoreRacy`/`LoadRacy`/`FillRacy` (`iresearch/common/atomic.hpp`).

## Code

- Reuse DuckDB's code paths. Where we write our own, it mirrors DuckDB's design unless a divergence was agreed, and is never slower, more allocating or more copying than the native path.
- A gap in something DuckDB implements is fixed by patching DuckDB's code, and our parallel version is deleted.
- The exception is the file formats engine in `iresearch/formats/`: for a format it takes over (CSV, JSON), it replaces DuckDB's reader, sniffer scanners and writer instead of patching them. It reaches parity on DuckDB's tests for that format, then DuckDB's implementation is deleted in the same change; a test whose expectation changes on purpose is changed there, with its reason in the pull request.
- A format's library (simdjson, cmark-gfm, ...) does only what really differs between formats: parsing that format's grammar. Everything else is the engine's shared code, optimized once for every format: reading and splitting the input, field values to types and back, both renderings, nulls and errors, pushdown, lookups, sniffing and writing.
- Vectors: one `Vector` per batch holds data and validity; a vector carries its size (no separate `count`; a writer sets child cardinality); a vector reused across calls is reset first; a table function emits at most `STANDARD_VECTOR_SIZE` rows per call, straight into its output; never `Flatten` or per-cell `GetValue` on hot paths, read through `UnifiedVectorFormat`; JSON is `VARCHAR` with the `JSON` alias, so dispatch on the full type.
- Internal bulk reads consume vectors inside the pipeline (a table function), never materialize and `Fetch`.
- The binder checks privileges where it resolves a name: a name from the statement goes through the binder's `entry_retriever`, which checks schema USAGE and CONNECT on another database, and it does so once: what binds after the lookup (a DML target's entry, a COPY format's bind, an error message) reads the entry it found, through the binding or the bind input, never by looking the name up again. A lookup states its check as its first argument: the retriever's take the `AclMode` the statement needs (`AclMode::NoRights` when visibility is all it needs), and `Catalog`'s take `NoCheck`, for internal lookups no statement's name reaches. `Catalog`'s forms without `NoCheck` are deprecated: new and changed lines state the check, untouched lines keep their call.

## Changing it

- A bug in upstream code: reproduce it on upstream DuckDB's `main` and search upstream first; port upstream's fix, naming its commit, when there is one, otherwise tell the user.
