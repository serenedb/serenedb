---
paths:
  - "iresearch/formats/**"
  - "iresearch/index/**"
  - "iresearch/utils/serializer/**"
  - "server/storage/**"
  - "server/catalog/**"
  - "scripts/codegen/serialization/**"
---

# Storage compatibility

For everything SereneDB writes: database files and their logs, the catalog, search index files.

- Compatibility is about the contents a reader gets back, never the bytes: the same data can be written differently on every run, so tests compare contents.
- A file never carries stale memory: a compression method writes every byte of the size it reports.

## Changing a format

Older releases refuse what they don't know, so most changes need no new version:

- **New field or option:** a default that keeps today's behaviour, written only when it differs, read as the default when missing.
- **Removed field:** read as deleted (`ReadDeletedProperty`; a struct member becomes `irs::utils::Deleted<T>`).
- **New enum value, variant or codec:** appended.
- **Never** reuse a field id or reorder struct members (positional serialization numbers them by position). A changed default, type or meaning is a new field or a new version.

A new storage version only for a change older releases would misread instead of refusing, or to stop reading old data: add `sdb_vN` to `iresearch/utils/serializer/version_map.json`; to stop reading older data, also raise its `sdb_readable_from`. It gets its own PR and a line in the release notes, and a value is never reused.

Test a format change the way a release meets old data: a fault point makes the writer produce the old shape, the test restarts and reads it back.

- Search index files: an object's fields, in the segment file (`.seg`) and the metadata it holds, are numbered from 0 through named constants, and every field written is read.
- Database files: checkpoint and log entries take their field ids from `scripts/codegen/serialization/`; replay refuses an entry it can't read instead of dropping it, and drops only a torn tail.
