# remote

What is somewhere else: other databases, reached through a foreign server or `ATTACH`, and files behind a network. There is a directory per system, since each has its own protocol, types and transactions. What all of them need is beside them: `source` is what a system implements, `plan`, `scan` and `write` are the operators on remote tables, and `register` names the systems.

| Directory | What is in it |
|---|---|
| `adbc` | any database that has an ADBC driver; the driver is a library loaded when a server first needs it |
| `clickhouse` | ClickHouse |
| `cloud` | credentials of the cloud providers, for all of the others |
| `cloud/aws`, `cloud/azure`, `cloud/gcp` | one provider each |
| `files` | HTTP as a file system |
| `files/azure` | Azure Blob Storage |
| `files/s3` | S3 |
| `iceberg` | Iceberg tables and catalogs |
| `iceberg/catalog` | a catalog: its tables, and committing changes to them |
| `iceberg/deletes` | deleted rows: by position, by value, as a bitmap |
| `iceberg/execution` | reading one task of a scan, and writing files anew |
| `iceberg/expression` | partition transforms |
| `iceberg/function` | SQL functions for Iceberg |
| `iceberg/metadata` | the metadata files: tables, snapshots, manifests |
| `iceberg/planning` | which files a scan reads |
| `iceberg/planning/metadata_io` | reading manifests as tables |
| `iceberg/rest` | the REST protocol of a catalog; the build generates its classes from `api.yaml` |
| `iceberg/statistics` | statistics of data files, and which files they rule out |
| `postgres` | PostgreSQL |
| `sql` | for the systems that speak SQL: sessions, statements, and writing SQL in their dialect |
