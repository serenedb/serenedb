---
title: "Parquet encryption: write and read encrypted files in SQL"
sidebar_label: Encryption
description: "Encrypt Parquet files in SQL: add an AES key with PRAGMA add_parquet_key, then name it in ENCRYPTION_CONFIG to write and read files with COPY and read_parquet."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Parquet encryption makes a Parquet file unreadable without its AES key, including the column names and the statistics. In SereneDB, `PRAGMA add_parquet_key` adds a key under a name, and `ENCRYPTION_CONFIG` uses that name to write and read files:

<SqlLogicTest id="data_import_and_export/parquet/encryption/write_and_read" />

A query without the key, or with a different one, fails:

<SqlLogicTest id="data_import_and_export/parquet/encryption/wrong_key" />

The files use the [Parquet Modular Encryption](https://github.com/apache/parquet-format/blob/master/Encryption.md) format, and one key encrypts the whole file. [Limits of Parquet encryption](#limitations) lists the parts of the format that SereneDB doesn't support.

## Add a key with PRAGMA add_parquet_key {#reading-and-writing-encrypted-files}

The first argument is a name of your choice. The second is the key: 16, 24 or 32 characters for AES-128, AES-192 or AES-256. A 256-bit key can also be in base64, which takes 44 characters:

<SqlLogicTest id="data_import_and_export/parquet/encryption/add_keys" />

The keys on this page are easy to guess. This shell command makes a random 256-bit key in base64:

```bash
openssl rand -base64 32
```

Write 128-bit and 192-bit keys as plain characters. Their base64 forms have 24 and 32 characters, so SereneDB takes them for plain 192-bit and 256-bit keys.

The keys belong to the whole server:

- Only a superuser can add a key. Other roles get the error `permission denied for function add_parquet_key`.
- Every session in every database can use a key by its name. A role that may [read server files](../../operate/security/privileges.md#server-files-and-urls) can decrypt a file while the server has its key.
- The server forgets the keys when it stops. Add them again after a restart.
- A second key with the same name replaces the first. Names are case-sensitive.

## Write an encrypted Parquet file {#writing-encrypted-parquet-files}

`ENCRYPTION_CONFIG` is an option of `COPY ... TO`. It combines with the other [write options](../../data/formats/parquet.md#tips-for-writing-parquet-files), such as `COMPRESSION` and `ROW_GROUP_SIZE`.

With `PARTITION_BY`, every file of the dataset is encrypted. The values in the folder names stay readable, so partition by a column that holds no secrets:

<SqlLogicTest id="data_import_and_export/parquet/encryption/partitions" />

## Read an encrypted Parquet file {#reading-encrypted-parquet-files}

`read_parquet` takes the key in the parameter `encryption_config`, as in the first example. `COPY ... FROM` takes it in the option `ENCRYPTION_CONFIG` and loads the file into a table:

<SqlLogicTest id="data_import_and_export/parquet/encryption/load" />

A view saves you from naming the key in every query:

<SqlLogicTest id="data_import_and_export/parquet/encryption/view" />

All files of one `read_parquet` call need the same key. Read files with different keys in separate calls and combine them with `UNION ALL`. Unencrypted files need a call of their own too.

`DESCRIBE` shows the columns of an encrypted file. `parquet_schema` and the other [metadata functions](metadata.md) take no key, so they fail:

<SqlLogicTest id="data_import_and_export/parquet/encryption/columns" />

## Pass the key itself with footer_key_value

`footer_key_value` takes the bytes of the key as `BYTEA` and needs no `PRAGMA add_parquet_key`. A role that isn't a superuser can use a key of its own this way:

<SqlLogicTest id="data_import_and_export/parquet/encryption/key_value" />

The key is part of the statement, and also of the definition of a view that contains it. Use `footer_key` where other people can read these.

## Errors with encrypted Parquet files

| Error | Cause |
|---|---|
| `File '...' is encrypted, but 'encryption_config' was not set` | The query names no key. |
| `File '...' is not encrypted, but 'encryption_config' was set` | The query names a key for an unencrypted file. |
| `Computed AES tag differs from read AES tag, are you using the right key?` | The key is a different one, or the file was changed after it was written. A query on a [file from PyArrow](#interoperability) can also fail this way with the right key. |
| `No key with name "..." exists. Add it with PRAGMA add_parquet_key('<key_name>','<key>');` | The key was never added, the server restarted since then, or the name is spelled differently. |
| `Invalid AES key. Not a plain AES key NOR a base64 encoded string` | The key doesn't have 16, 24 or 32 characters. |
| `Invalid AES key. Must have a length of 128, 192, or 256 bits (16, 24, or 32 bytes)` | The key is in base64 and decodes to a different length. |
| `Invalid AES key length for GCM` | The value of `footer_key_value` doesn't have 16, 24 or 32 bytes. |

## Limits of Parquet encryption {#limitations}

The key in `footer_key` encrypts the footer and all columns. The Parquet format also allows a separate key for a column, which SereneDB rejects:

<SqlLogicTest id="data_import_and_export/parquet/encryption/column_keys" />

The other limits:

- `AES_GCM_V1` is the only algorithm. A file with the other algorithm of the format fails with `File '...' is encrypted with AES_GCM_CTR_V1, but only AES_GCM_V1 is supported`.
- SereneDB can't read files that combine encrypted columns with an unencrypted footer.
- An encrypted file has no bloom filters, even with the option `WRITE_BLOOM_FILTER true`.

## Read Parquet files encrypted by PyArrow {#interoperability}

SereneDB reads files that PyArrow encrypts with one key for the footer and all columns. The function for that, `create_encryption_properties`, needs PyArrow 25 or later:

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

<SqlLogicTest id="data_import_and_export/parquet/encryption/from_pyarrow" />

Files from PyArrow have these limits:

- A `WHERE` on the file itself fails with `Computed AES tag differs from read AES tag, are you using the right key?`, so filter in the table.
- Each column of a row group has to fit in one data page. The three settings in the Python code take care of it as long as 20,000 values of a column take less than 64 MB. For larger values, lower `row_group_size`.
- Columns with lists or structs can't be read.
- Files written with `aad_prefix`, `plaintext_footer=True` or `data_page_version="2.0"` can't be read.
- `CryptoFactory` encrypts each file with a generated data key and stores that key wrapped by a key management service. SereneDB reads such a file when you pass the unwrapped data key in `footer_key_value`.

PyArrow can't decrypt files that SereneDB encrypts and fails with `Failed decryption finalization`. Encrypt a file with PyArrow when both need to read it.

## Speed and size of encrypted Parquet files {#performance-implications}

Writing and reading an encrypted file is slower than writing and reading an unencrypted one, since encryption takes extra processor time. The size stays about the same.

Filters on a sorted column skip the same row groups as in an unencrypted file. A filter that looks for a single value in an unsorted column, such as `email = 'ana@example.com'`, reads more, because it has no bloom filters to skip row groups with.

## See also

- [Parquet files](../../data/formats/parquet.md): read, write and search Parquet files.
- [Encryption of S3 objects](../../data/object-storage/index.md#requester-pays-and-encryption): let the object store encrypt the files, with your key or with AWS KMS.
