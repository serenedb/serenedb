# remote

What is somewhere else: other databases attached to ours, and files behind a network. There is a directory per system, since each has its own protocol, types and transactions. What several of them need is in `common`.

| Directory | What is in it |
|---|---|
| `clickhouse` | ClickHouse as an attached database |
| `clickhouse/storage` | its catalog, transactions, and changes to its tables |
| `cloud` | credentials of the cloud providers, for all of the others |
| `cloud/aws`, `cloud/azure`, `cloud/gcp` | one provider each |
| `common` | what the attached databases share |
| `common/attached` | a catalog and its tables that belong to another database |
| `common/optimizer` | passing aggregates, ORDER BY and LIMIT on to it |
| `common/pool` | connections kept for reuse |
| `common/query` | writing a query in its dialect |
| `common/table_scan` | passing filters on to it |
| `files` | HTTP as a file system |
| `files/azure` | Azure Blob Storage |
| `files/s3` | S3 |
| `iceberg` | Iceberg tables |
| `iceberg/authorization` | logging in to a catalog |
| `iceberg/catalog` | the catalog as an attached database |
| `iceberg/deletes` | deleted rows: by position, by value, as a bitmap |
| `iceberg/ducklake` | an Iceberg table as a DuckLake one |
| `iceberg/execution` | the operators that change a table |
| `iceberg/expression` | partition transforms, and statistics of values |
| `iceberg/function` | SQL functions for Iceberg |
| `iceberg/maintenance` | rewriting small files |
| `iceberg/metadata` | the metadata files: tables, snapshots, manifests |
| `iceberg/planning` | which files a scan reads |
| `iceberg/planning/metadata_io` | reading manifests as tables |
| `iceberg/rest` | the REST protocol of a catalog |
| `iceberg/statistics` | statistics of the files a query writes |
| `iceberg/transaction` | transactions |
| `postgres` | PostgreSQL as an attached database |
| `postgres/storage` | its catalog, transactions, and changes to its tables |
