---
redirect_from:
    - /docs/data_import_and_export/parquet/encryption
    - /docs/data_import_and_export/parquet/metadata
title: Parquet metadata and encryption
description: "Inspect a Parquet file's schema, row groups, statistics and Bloom filters in SQL, and write and read Parquet files encrypted with an AES key."
sidebar_position: 5
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A Parquet file carries a footer that describes its schema, its row groups and the statistics of every column chunk. SereneDB reads that footer with a set of table functions, and it can also write and read files whose footer and data are encrypted with an AES key.

## Read the metadata of a Parquet file

Each function below takes a file path, a glob pattern or a list of paths. For the column names and SQL types of a file, `DESCRIBE` is shorter:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_003" />

<a id="parquet-metadata"></a>

### Row groups and column statistics: parquet_metadata

`parquet_metadata` returns one row for each column chunk of each row group. Its columns show the physical type, the compression and encodings, the byte offsets and sizes, and the statistics: minimum, maximum, NULL count and, when the writer stored it, the distinct count. The statistics tell you which row groups a filter on a column can skip, and they give a quick view of what a column holds:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_001" />

A glob pattern reads the footers of many files in one query, and the files are processed in parallel:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_002" />

All columns of `parquet_metadata` and their types:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_009" />

<a id="parquet-schema"></a>

### Physical schema: parquet_schema

`parquet_schema` returns the schema exactly as the footer stores it: the root element, then one row per field with its Parquet physical type, repetition, converted and logical types, and the SQL type SereneDB reads it as. Use it to see how a file encodes a column; for the plain list of names and types, `DESCRIBE` above is enough:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_004" />

All columns of `parquet_schema` and their types:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_010" />

<a id="parquet-file-metadata"></a>

### File-level metadata: parquet_file_metadata

`parquet_file_metadata` returns one row per file, with the writer that created it, the row and row group counts, the format version and the footer size. It takes no `encryption_config`, so a file with an [encrypted footer](#encrypt-parquet-files) fails with `File '...' is encrypted, but 'encryption_config' was not set`, and the `encryption_algorithm` column stays empty for the files it reads:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_005" />

All columns of `parquet_file_metadata` and their types:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_011" />

<a id="parquet-key-value-metadata"></a>

### Custom key-value pairs: parquet_kv_metadata

`parquet_kv_metadata` returns the custom key-value pairs a writer stored in the footer, such as the ones `COPY` writes with the `KV_METADATA` option. The `key` and `value` columns have the type `BLOB`, so they are shown in hexadecimal:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_006" />

All columns of `parquet_kv_metadata` and their types:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_012" />

<a id="full-metadata"></a>

### Everything in one row: parquet_full_metadata

`parquet_full_metadata` returns one row per file. Its columns hold the results of `parquet_file_metadata`, `parquet_metadata`, `parquet_schema` and `parquet_kv_metadata` for that file, each as an array of structs. The length of each array follows the layout of the file: this one has three column chunks, four schema elements and no key-value pairs:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_007" />

The structs in each array have the same fields as the columns of the matching function. `SELECT * FROM parquet_full_metadata('test.parquet')` returns all of them.

### Bloom filters

A Bloom filter lets a query on a highly selective condition, such as one value of an ID, skip the row groups that can't hold that value. SereneDB writes a Bloom filter for every column chunk that is dictionary-encoded, as controlled by [`WRITE_BLOOM_FILTER`](parquet.md#tips-for-writing-parquet-files), and reads Bloom filters for columns of these types:

-   Integer types: `TINYINT`, `UTINYINT`, `SMALLINT`, `USMALLINT`, `INTEGER`, `UINTEGER`, `BIGINT`, `UBIGINT`, `HUGEINT`, `UHUGEINT`
-   Floating-point types: `FLOAT`, `DOUBLE`
-   `DECIMAL` with a precision of 18 or less
-   `VARCHAR`, `BLOB` and `UUID`
-   Date and time types: `DATE`, `TIME`, `TIMETZ`, `TIMESTAMP`, `TIMESTAMPTZ`, `INTERVAL`

A `BOOLEAN` column, a `DECIMAL` column with a precision above 18 and every column of an [encrypted file](#encrypt-parquet-files) get no Bloom filter.

`parquet_bloom_probe(filename, column_name, value)` tells you, for each row group, whether its Bloom filter rules out the value in that column. `bloom_filter_excludes` is `true` for a row group the filter excludes:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/example_008" />

## Encrypt Parquet files

An encrypted Parquet file can't be read without its AES key, and that includes its column names and statistics. `PRAGMA add_parquet_key` registers a key under a name, and the `ENCRYPTION_CONFIG` option names the key when you write or read a file:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/write_and_read" />

Reading the file without a key, or with another key, fails:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/wrong_key" />

SereneDB writes the [Parquet Modular Encryption](https://github.com/apache/parquet-format/blob/master/Encryption.md) format, with one key for the whole file. [Limits of Parquet encryption](#limitations) lists the parts of the format that SereneDB doesn't support.

### Add a key with PRAGMA add_parquet_key {#reading-and-writing-encrypted-files}

The first argument is a name you choose. The second is the key itself: 16, 24 or 32 characters give AES-128, AES-192 or AES-256. A 256-bit key can also be given in base64, as 44 characters:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/add_keys" />

The keys on this page are easy to guess. This shell command makes a random 256-bit key in base64:

```bash
openssl rand -base64 32
```

Give 128-bit and 192-bit keys as plain characters. In base64 they take 24 and 32 characters, and SereneDB reads strings of those lengths as plain 192-bit and 256-bit keys.

The keys belong to the whole server:

- Only a superuser can add a key. Other roles get the error `permission denied for function add_parquet_key`.
- Every session in every database can use a key by its name. A role that may [read server files](../../operate/security/privileges.md#server-files-and-urls) can decrypt a file while the server has its key.
- The server forgets the keys when it stops. Add them again after a restart.
- Adding a key under a name that exists replaces the old key. Names are case-sensitive.

### Write an encrypted Parquet file {#writing-encrypted-parquet-files}

`ENCRYPTION_CONFIG` is an option of `COPY ... TO`. It works together with the other [write options](parquet.md#tips-for-writing-parquet-files), such as `COMPRESSION` and `ROW_GROUP_SIZE`.

With `PARTITION_BY`, every file of the dataset is encrypted. The values in the folder names stay readable, so partition by a column that holds no secrets:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/partitions" />

### Read an encrypted Parquet file {#reading-encrypted-parquet-files}

`read_parquet` takes the key in the parameter `encryption_config`, as in the first example. `COPY ... FROM` takes it in the option `ENCRYPTION_CONFIG` and loads the file into a table:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/load" />

A view keeps you from naming the key in every query:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/view" />

All files of one `read_parquet` call need the same key. Read files with different keys in separate calls and combine them with `UNION ALL`. Unencrypted files need a call of their own too.

`DESCRIBE` shows the columns of an encrypted file. `parquet_schema` and the other [metadata functions](#read-the-metadata-of-a-parquet-file) take no key, so they fail:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/columns" />

### Pass the key itself with footer_key_value

`footer_key_value` takes the bytes of the key as `BYTEA` and needs no `PRAGMA add_parquet_key`. A role that isn't a superuser can use a key of its own this way:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/key_value" />

The key is part of the statement, and also of the definition of a view that contains it. Use `footer_key` where other people can read these.

### Errors with encrypted Parquet files

| Error | Cause |
|---|---|
| `File '...' is encrypted, but 'encryption_config' was not set` | The query names no key. |
| `File '...' is not encrypted, but 'encryption_config' was set` | The query names a key for an unencrypted file. |
| `Computed AES tag differs from read AES tag, are you using the right key?` | The key is a different one, or the file was changed after it was written. A query on a [file from PyArrow](#interoperability) can also fail this way with the right key. |
| `No key with name "..." exists. Add it with PRAGMA add_parquet_key('<key_name>','<key>');` | The key was never added, the server restarted since then, or the name is spelled differently. |
| `Invalid AES key. Not a plain AES key NOR a base64 encoded string` | The key doesn't have 16, 24 or 32 characters. |
| `Invalid AES key. Must have a length of 128, 192, or 256 bits (16, 24, or 32 bytes)` | The key is in base64 and decodes to a different length. |
| `Invalid AES key length for GCM` | The value of `footer_key_value` doesn't have 16, 24 or 32 bytes. |

### Limits of Parquet encryption {#limitations}

The key in `footer_key` encrypts the footer and all columns. The Parquet format also allows a separate key for a column, which SereneDB rejects:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/column_keys" />

The other limits:

- `AES_GCM_V1` is the only algorithm. A file with the other algorithm of the format fails with `File '...' is encrypted with AES_GCM_CTR_V1, but only AES_GCM_V1 is supported`.
- SereneDB can't read files that combine encrypted columns with an unencrypted footer.
- An encrypted file has no Bloom filters, even with the option `WRITE_BLOOM_FILTER true`.

### Read Parquet files encrypted by PyArrow {#interoperability}

SereneDB reads files that the Arrow C++ library, used for example through PyArrow, encrypts with one key for the footer and all columns. The function for that, `create_encryption_properties`, needs PyArrow 25 or later:

```python
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe

orders = pa.table({
    "id": [1, 2, 3],
    "customer": ["Ana", "Ben", "Cleo"],
    "amount": [19.9, 45.0, 80.0],
})

pq.write_table(
    orders,
    "/data/orders.parquet",
    row_group_size=20_000,
    data_page_size=64 * 1024 * 1024,
    use_dictionary=False,
    encryption_properties=pe.create_encryption_properties(
        b"0123456789abcdef0123456789abcdef"
    ),
)
```

Load the file into a table, then query the table:

<SqlLogicTest id="data/formats/parquet-metadata-and-encryption/from_pyarrow" />

Files from PyArrow have these limits:

- A `WHERE` on the file itself fails with `Computed AES tag differs from read AES tag, are you using the right key?`, so filter in the table.
- Each column of a row group has to fit in one data page. The three settings in the Python code take care of it as long as 20,000 values of a column take less than 64 MB. For larger values, lower `row_group_size`.
- Columns with lists or structs can't be read.
- Files written with `aad_prefix`, `plaintext_footer=True` or `data_page_version="2.0"` can't be read.
- `CryptoFactory` encrypts each file with a generated data key and stores that key wrapped by a key management service. SereneDB reads such a file when you pass the unwrapped data key in `footer_key_value`.

PyArrow can't decrypt files that SereneDB encrypts and fails with `Failed decryption finalization`. Encrypt a file with PyArrow when both need to read it.

### Speed and size of encrypted Parquet files {#performance-implications}

Writing and reading an encrypted file is slower than writing and reading an unencrypted one, since encryption takes extra processor time. The size stays about the same.

Filters on a sorted column skip the same row groups as in an unencrypted file. A filter that looks for a single value in an unsorted column, such as `email = 'ana@example.com'`, reads more, because it has no Bloom filters to skip row groups with.

## See also

- [Parquet files](parquet.md): read, write and search Parquet files.
- [Encryption of S3 objects](../object-storage/index.md#requester-pays-and-encryption): let the object store encrypt the files, with your key or with AWS KMS.
