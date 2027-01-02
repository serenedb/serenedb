---
title: Error codes
description: "Look up the SQLSTATE codes SereneDB returns and what raises each one, and read the code of an error in psql or a driver."
sidebar_position: 2
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

Every error, warning and notice that SereneDB sends over the PostgreSQL protocol carries a SQLSTATE: a code of five characters that names its condition. The first two characters name the class of the condition. The codes are PostgreSQL's, each with the condition name PostgreSQL gives it, so an error handler checks for the same codes as with PostgreSQL, such as `23505` for a unique violation or `40001` for a serialization failure. [Differences from PostgreSQL](#differences-from-postgresql) lists the errors that get another code than in PostgreSQL.

## Read the code of an error

In `psql`, `\set VERBOSITY verbose` shows the code in front of each message:

```text
postgres=# \set VERBOSITY verbose
postgres=# INSERT INTO accounts VALUES (1, 'alice');
ERROR:  23505: duplicate key value violates unique constraint "accounts_pkey"
DETAIL:  Key (id)=(1) already exists.
SCHEMA NAME:  public
TABLE NAME:  accounts
CONSTRAINT NAME:  accounts_pkey
```

`\errverbose` shows the last error again with its code, and `\set VERBOSITY sqlstate` shows the code alone. After each statement, the `psql` variable `SQLSTATE` holds its code, `00000` after a success, and `LAST_ERROR_SQLSTATE` the code of the last error, as `\echo :LAST_ERROR_SQLSTATE` prints.

`psql` shows no code when a login fails, as for a wrong password. The server sends the code all the same, and a driver reports it.

Drivers report the code with the error they raise, such as psycopg in `sqlstate`, JDBC in `getSQLState()` and node-postgres in `code`.

The error of a `NOT NULL` column or of a `CHECK`, `UNIQUE`, `PRIMARY KEY` or `FOREIGN KEY` constraint also carries the names of the schema, the table and the column or constraint. The table is the one that has the constraint, also when a foreign key refuses to delete a row of the table it refers to; a table the role [cannot see](../operate/security/privileges.md#what-other-roles-can-see) is not named. The error of a value that a domain refuses carries the names of the schema, the domain and its `CHECK` constraint. `\errverbose` shows them, and drivers have them beside the code, such as psycopg in `diag.table_name`, `diag.column_name`, `diag.datatype_name` and `diag.constraint_name`.

An error about a place in the statement carries its position. `psql` prints the line with a mark below the place, and drivers have the position beside the code, such as psycopg in `diag.statement_position`. A statement that PostgreSQL has and SereneDB does not is marked the same way:

```text
postgres=# SELECT * FROM accounts WHERE id = 1 FOR UPDATE;
ERROR:  FOR UPDATE is not supported by SereneDB yet
LINE 1: SELECT * FROM accounts WHERE id = 1 FOR UPDATE;
                                            ^
```

`pg_input_error_info` returns the message and the code that a text would fail with when cast to a type, without raising the error. A text that casts gives `NULL`:

<SqlLogicTest id="reference/error-codes/input_error_info" />

Notices and warnings carry codes too. A notice has `00000`, and a warning `01000` or a code of its own, such as `25P01` for a `COMMIT` outside a transaction:

```text
WARNING:  25P01: there is no transaction in progress
```

## Codes by class

The tables list the codes SereneDB returns, with the condition name of each code and what raises it. In the messages, names such as `t` and `shop` stand for your own objects.

An error that an [attached](./sql/statements/attach.md) PostgreSQL or ClickHouse server answers with has the code of that error: a statement that the other server cancels by its own time limit ends in `57014`, too. The context of the error shows the command that was sent to the server.

### Class 00: Successful completion

| Code | Name | Raised when |
| --- | --- | --- |
| `00000` | `successful_completion` | A notice tells what a statement did, such as `drop cascades to view v` |

### Class 01: Warning

| Code | Name | Raised when |
| --- | --- | --- |
| `01000` | `warning` | A statement runs and warns about something, such as `PID 999999 is not a PostgreSQL backend process` from `pg_terminate_backend` |
| `01006` | `privilege_not_revoked` | `REVOKE` by a role without the grant option revokes nothing: `no privileges could be revoked for "t"` |
| `01007` | `privilege_not_granted` | `GRANT` by a role without the grant option grants nothing: `no privileges were granted for "t"` |

### Class 08: Connection exception

| Code | Name | Raised when |
| --- | --- | --- |
| `08001` | `sqlclient_unable_to_establish_sqlconnection` | A [foreign server](./sql/statements/create-server.md) or an attached database cannot be reached or refuses the login: `could not connect to server "shop": connection refused` |
| `08006` | `connection_failure` | A foreign server or an attached database closes the connection: `server "shop" closed the connection`. Also, a subscription cannot reach its publisher or loses the connection: `subscription "s" could not connect to the publisher`. Also, a server that holds a file answers with HTTP 408, 502 or 504: `HTTP GET error on 'http://host/x.csv' (HTTP 504 Gateway Timeout)` |
| `08007` | `transaction_resolution_unknown` | A foreign server or an attached database does not answer a commit: `server "shop" did not confirm the commit`. The changes may be there or not, so check the data before you make them again. Also, S3 does not answer the request that finishes an upload, and the file may be there or not |
| `08P01` | `protocol_violation` | A client sends a message the protocol does not allow, such as `bind message supplies 0 parameters, but prepared statement "s1" requires 1` |

### Class 0A: Feature not supported

| Code | Name | Raised when |
| --- | --- | --- |
| `0A000` | `feature_not_supported` | A statement asks for something SereneDB does not have: `transaction isolation level "serializable" is not supported`. Also a statement or clause that only PostgreSQL has: `SAVEPOINT is not supported by SereneDB yet` |

### Class 0L: Invalid grantor

| Code | Name | Raised when |
| --- | --- | --- |
| `0LP01` | `invalid_grant_operation` | A role grant would make a role a member of itself: `role "r2" is a member of role "r1"` |

### Class 10: XQuery error

| Code | Name | Raised when |
| --- | --- | --- |
| `10608` | `invalid_argument_for_xquery` | `xpath` gets a broken path: `invalid XPath expression`, or an empty one: `empty XPath expression` |

### Class 21: Cardinality violation

| Code | Name | Raised when |
| --- | --- | --- |
| `21000` | `cardinality_violation` | `INSERT ... ON CONFLICT DO UPDATE` or `MERGE` would change one row twice: `ON CONFLICT DO UPDATE command cannot affect row a second time`. Also a scalar subquery that returns more than one row |

### Class 22: Data exception

| Code | Name | Raised when |
| --- | --- | --- |
| `22000` | `data_exception` | A value has no valid result, such as a range with its bounds in the wrong order: `range lower bound must be less than or equal to range upper bound` |
| `22003` | `numeric_value_out_of_range` | Arithmetic leaves the range of its type: `Overflow in addition of INT32 (2147483647 + 1)!`. Also a number, or a text that holds one, that the type of a cast has no room for: `Could not convert string '99999999999' to INT32` |
| `22004` | `null_value_not_allowed` | A function gets `NULL` where it needs a value: `null values cannot be formatted as an SQL identifier` |
| `22007` | `invalid_datetime_format` | A text cast to a date, time, timestamp or interval does not have its form: `invalid date field format: "abc", expected format is (YYYY-MM-DD)`. Also `to_date` or `to_timestamp` cannot read the text with its format: `invalid value "abc" for "YYYY"` |
| `22008` | `datetime_field_overflow` | A date or a time does not exist or is out of the range of its type: `date field value out of range: "2024-02-30"` |
| `22009` | `invalid_time_zone_displacement_value` | A time zone offset is out of its range, as in `'12:00+99'::TIMETZ` or in a text that `to_timestamp` reads: `time zone displacement out of range` |
| `2200C` | `invalid_use_of_escape_character` | A `SIMILAR` pattern of `substring` has more than two escaped double quotes: `SQL regular expression may not contain more than two escape-double-quote separators` |
| `2200H` | `sequence_generator_limit_exceeded` | `nextval` passes the limit of a sequence: `nextval: reached maximum value of sequence "s" (2)` |
| `2200M` | `invalid_xml_document` | A text cast to `xml` is not a well-formed document while `xmloption` is `document`: `invalid XML document` |
| `2200N` | `invalid_xml_content` | A text cast to `xml` is not well-formed: `invalid XML content` |
| `2200S` | `invalid_xml_comment` | `xmlcomment` gets a text that holds `--`: `invalid XML comment` |
| `22011` | `substring_error` | `substring` of a `BYTEA` gets a negative length: `negative substring length not allowed` |
| `22012` | `division_by_zero` | A number is divided by zero: `Division by zero in expression (1 / 0). Use TRY(...) to return NULL for this expression.` |
| `22013` | `invalid_preceding_or_following_size` | A window frame gets a negative offset: `Window ROWS PRECEDING expression cannot be negative` |
| `22014` | `invalid_argument_for_ntile_function` | `ntile` gets a number below 1: `Argument for ntile must be greater than zero` |
| `22015` | `interval_field_overflow` | A field of an interval is out of its range: `interval field value out of range: "2147483648 months"` |
| `2201B` | `invalid_regular_expression` | A regular expression has a mistake: `invalid regular expression: missing ): (` |
| `2201E` | `invalid_argument_for_logarithm` | A logarithm gets zero or a negative number: `cannot take logarithm of zero` |
| `2201F` | `invalid_argument_for_power_function` | `power` or `sqrt` gets a number it can't take: `a negative number raised to a non-integer power yields a complex result` |
| `2201G` | `invalid_argument_for_width_bucket_function` | `width_bucket` gets a count below 1 or bounds it cannot use: `count must be greater than zero` |
| `2201W` | `invalid_row_count_in_limit_clause` | `LIMIT` gets a negative number: `LIMIT/OFFSET cannot be negative`. Also a percentage that is not between 0 and 100 |
| `2201X` | `invalid_row_count_in_result_offset_clause` | `OFFSET` gets a negative number: `LIMIT/OFFSET cannot be negative` |
| `22021` | `character_not_in_repertoire` | Bytes are not valid UTF-8: `invalid byte sequence for encoding "UTF8": 0xff`. Also a CSV file that is not in the encoding given for it: `File is not utf-16 encoded` |
| `22023` | `invalid_parameter_value` | An argument or a setting gets a value it does not take: `SETSEED accepts seed values between -1.0 and 1.0, inclusive` |
| `22025` | `invalid_escape_sequence` | An `ESCAPE` has more than one character: `invalid escape string`. Also a `LIKE` pattern that ends in its escape character |
| `22026` | `string_data_length_mismatch` | An operator gets two bit strings of different lengths: `Cannot AND bit strings of different sizes` |
| `2202E` | `array_subscript_error` | An array has the wrong shape for a function: `array must have even number of elements` from `json_object`. Also a list cast to an array of another size, and a count that `trim_array` cannot take off the array: `number of elements to trim must be between 0 and 3` |
| `2202H` | `invalid_tablesample_argument` | `TABLESAMPLE` gets a size out of its range: `the sample percentage must be between 0 and 100, not 150` |
| `22030` | `duplicate_json_object_key_value` | `variant_group_object` gets a key twice: `variant_group_object contains duplicate key "a"` |
| `22P02` | `invalid_text_representation` | A text does not have the form of the type it is cast to: `Could not convert string 'abc' to INT32` |
| `22P03` | `invalid_binary_representation` | Bytes do not hold a value of the type: `incorrect binary data format in bind parameter 1` for a parameter in binary format, `invalid input length for type uuid: expected 16 bytes, got 1` for a cast |
| `22P04` | `bad_copy_file_format` | A row of `COPY ... FROM` does not fit the table or the format: `extra data after last expected column`. Also a file that is damaged or not of the format it is read as: `"x.parquet" is not a Parquet file` |
| `22P05` | `untranslatable_character` | A character has no equivalent in the target encoding: `character with byte sequence 0xe2 0x82 0xac in encoding "UTF8" has no equivalent in encoding "LATIN1"` |

### Class 23: Integrity constraint violation

| Code | Name | Raised when |
| --- | --- | --- |
| `23502` | `not_null_violation` | A row has `NULL` in a `NOT NULL` column: `null value in column "b" of relation "t" violates not-null constraint`. The detail shows the row to a role that may read the table |
| `23503` | `foreign_key_violation` | A row refers to a key that does not exist: `insert or update on table "child" violates foreign key constraint "child_a_fkey"` |
| `23505` | `unique_violation` | A row repeats a key: `duplicate key value violates unique constraint "t_pkey"` |
| `23514` | `check_violation` | A row fails a `CHECK` constraint: `new row for relation "t" violates check constraint "t_c_check"`. The detail shows the row to a role that may read the table |

### Class 25: Invalid transaction state

| Code | Name | Raised when |
| --- | --- | --- |
| `25001` | `active_sql_transaction` | A statement that cannot run in a transaction block runs in one: `DROP DATABASE cannot run inside a transaction block`. As a warning, `BEGIN` inside a transaction: `there is already a transaction in progress` |
| `25006` | `read_only_sql_transaction` | A read-only transaction writes: `cannot execute INSERT in a read-only transaction` |
| `25P01` | `no_active_sql_transaction` | `COMMIT` or `ROLLBACK` runs outside a transaction, as a warning: `there is no transaction in progress` |
| `25P02` | `in_failed_sql_transaction` | A statement follows an error in the same transaction: `current transaction is aborted, commands ignored until end of transaction block` |

### Class 26: Invalid SQL statement name

| Code | Name | Raised when |
| --- | --- | --- |
| `26000` | `invalid_sql_statement_name` | `EXECUTE` or a client names a prepared statement that does not exist: `prepared statement "p" does not exist` |

### Class 28: Invalid authorization specification

| Code | Name | Raised when |
| --- | --- | --- |
| `28000` | `invalid_authorization_specification` | A login that the rules refuse, or a role that may not log in: `role "r" is not permitted to log in`. Also an AI provider that rejects its key, and a server that holds a file and answers with HTTP 401 |
| `28P01` | `invalid_password` | A login with a wrong password, or as a role that does not exist: `password authentication failed for user "alice"` |

### Class 2B: Dependent privilege descriptors still exist

| Code | Name | Raised when |
| --- | --- | --- |
| `2BP01` | `dependent_objects_still_exist` | A `DROP` without `CASCADE` meets objects that depend on its object: `cannot drop table t because other objects depend on it` |

### Class 2F: SQL routine exception

| Code | Name | Raised when |
| --- | --- | --- |
| `2F003` | `prohibited_sql_statement_attempted` | A subscription created by a role that is not a superuser has no password in its connection string: `password is required` |

### Class 34: Invalid cursor name

| Code | Name | Raised when |
| --- | --- | --- |
| `34000` | `invalid_cursor_name` | A statement names a cursor that isn't open: `cursor "c" does not exist`. Also a client that runs or describes a portal that does not exist |

### Class 38: External routine exception

| Code | Name | Raised when |
| --- | --- | --- |
| `38000` | `external_routine_exception` | The request of an [AI function](./sql/functions/ai.md#errors) fails for a row: `ai_generate: model reply was cut off at max_tokens (1024)` |

### Class 39: External routine invocation exception

| Code | Name | Raised when |
| --- | --- | --- |
| `39000` | `external_routine_invocation_exception` | An encrypted Parquet file is read with the wrong key: `Computed AES tag differs from read AES tag, are you using the right key?` |

### Class 3D: Invalid catalog name

| Code | Name | Raised when |
| --- | --- | --- |
| `3D000` | `invalid_catalog_name` | A statement or a login names a database that does not exist: `database "shop" does not exist` |

### Class 3F: Invalid schema name

| Code | Name | Raised when |
| --- | --- | --- |
| `3F000` | `invalid_schema_name` | A statement names a schema that does not exist: `schema "s" does not exist` |

### Class 40: Transaction rollback

| Code | Name | Raised when |
| --- | --- | --- |
| `40000` | `transaction_rollback` | An attached PostgreSQL or a foreign server rolls a transaction back when it should commit, because a statement of it failed there: `server "shop" rolled back the transaction` |
| `40001` | `serialization_failure` | Two transactions change the same row, or the same table, view, role or other object, and the one that commits second fails, at the latest at `COMMIT`: `could not serialize access due to concurrent update`. A statement that changes the columns, constraints or indexes of a table fails at once while another transaction does: `table "orders" is being changed by another transaction`. Also a file on a remote server that changes while a statement reads it: `ETag on reading file "s3://bucket/x.parquet" was initially ...`. Run the transaction again |

### Class 42: Syntax error or access rule violation

| Code | Name | Raised when |
| --- | --- | --- |
| `42501` | `insufficient_privilege` | The role lacks a privilege: `permission denied for table t`. Also a file that the server is not allowed to open: `Cannot open file "/etc/x.csv": Permission denied`, or that a remote server refuses with HTTP 403 |
| `42601` | `syntax_error` | A statement does not parse: `syntax error at or near "1"` |
| `42602` | `invalid_name` | A name has a form that its place does not take, as in a `regclass` cast: `invalid name syntax` |
| `42701` | `duplicate_column` | A column gets a name that another one of the table has: `column "a" of relation "t" already exists`. Also a statement that names a column twice: `column "a" specified more than once` |
| `42702` | `ambiguous_column` | A column name matches columns of several tables: `Ambiguous reference to column name "a" (use: 't.a' or 'u.a')` |
| `42703` | `undefined_column` | A column does not exist: `Referenced column "x" not found in FROM clause!` |
| `42704` | `undefined_object` | An object such as a role, a setting or a type does not exist: `role "r" does not exist`. Also an AI provider that answers with HTTP 404 |
| `42710` | `duplicate_object` | An object such as a role or a secret exists already: `role "r" already exists` |
| `42712` | `duplicate_alias` | Two tables of a `FROM` clause or two `WITH` queries have the same name: `Duplicate CTE name "c"` |
| `42723` | `duplicate_function` | A function gets the name and the argument types of another one: `function "f" already exists with same argument types` |
| `42725` | `ambiguous_function` | A function name matches several functions where it must name one, as in a `regproc` cast: `more than one function named "abs"` |
| `42803` | `grouping_error` | A column is neither grouped nor aggregated: `column "a" must appear in the GROUP BY clause or must be part of an aggregate function` |
| `42804` | `datatype_mismatch` | A value has a type its place does not take: `Column 'm' has unsupported type MAP(VARCHAR, INTEGER) and can not be indexed`. Also values that need one type and have none in common: `Cannot mix values of type BOOLEAN and DATE in COALESCE operator - an explicit cast is required` |
| `42809` | `wrong_object_type` | A statement for one kind of object names another kind: `"t" is not a view`. Also a call that asks a function for what only window functions do: `RESPECT/IGNORE NULLS is not supported for non-window functions` |
| `42830` | `invalid_foreign_key` | A foreign key refers to columns that no primary key or unique constraint covers: `there is no unique constraint matching given keys for referenced table "t"` |
| `42846` | `cannot_coerce` | A type has no cast to the other one: `cannot cast UUID to INTEGER` |
| `42883` | `undefined_function` | A function does not exist: `function "f" does not exist`. Also two types that do not compare: `Cannot compare values of type BOOLEAN and type DATE - an explicit cast is required` |
| `428C9` | `generated_always` | A statement gives a generated column a value: `cannot insert a non-DEFAULT value into column "b"` |
| `42939` | `reserved_name` | A name uses a reserved prefix: `unacceptable schema name "pg_mine"` |
| `42P01` | `undefined_table` | A table, view or sequence does not exist, or the role cannot see it: `relation "t" does not exist`. Also a column of a table that the `FROM` clause does not name: `Referenced table "u" not found!` |
| `42P02` | `undefined_parameter` | A statement with a parameter runs without a value for it: `Values were not provided for the following parameters: 1`. Also an operator signature in a `regoperator` cast that leaves out an argument type: `missing argument` |
| `42P03` | `duplicate_cursor` | `DECLARE` takes a name in use: `cursor "c" already exists`. Also a client that binds a portal under such a name |
| `42P04` | `duplicate_database` | `CREATE DATABASE` names a database that exists: `database "postgres" already exists` |
| `42P05` | `duplicate_prepared_statement` | A prepared statement gets a name in use: `prepared statement "p" already exists` |
| `42P06` | `duplicate_schema` | `CREATE SCHEMA` names a schema that exists: `schema "public" already exists` |
| `42P07` | `duplicate_table` | `CREATE TABLE` names a table that exists: `relation "t" already exists` |
| `42P09` | `ambiguous_alias` | A table name matches tables of several schemas: `Ambiguous reference to table "t" (use: a.t or b.t)` |
| `42P10` | `invalid_column_reference` | The target of `ON CONFLICT` has no unique constraint or index: `The specified columns as conflict target are not referenced by a UNIQUE/PRIMARY KEY CONSTRAINT or INDEX` |
| `42P11` | `invalid_cursor_definition` | The options of `DECLARE` contradict each other: `cannot specify both SCROLL and NO SCROLL` |
| `42P13` | `invalid_function_definition` | The parameters of a function or macro do not fit together: `Duplicate parameter 'a' in macro definition` |
| `42P16` | `invalid_table_definition` | A definition of a table is not valid, such as a second primary key: `multiple primary keys for table "t" are not allowed`. Also a change that would break it, such as `DROP NOT NULL` on a key column: `column "a" is in a primary key` |
| `42P17` | `invalid_object_definition` | The definition of an object is not valid: `tablespace location cannot be in memory` |
| `42P18` | `indeterminate_datatype` | A prepared statement skips the number of a parameter: `could not determine data type of parameter $1` |
| `42P20` | `windowing_error` | A window function stands where it cannot: `window function calls cannot be nested` |
| `42P21` | `collation_mismatch` | One expression has texts of two collations: `Cannot combine types with different collation!` |

### Class 53: Insufficient resources

| Code | Name | Raised when |
| --- | --- | --- |
| `53000` | `insufficient_resources` | An AI provider answers that the account's quota is used up. Also a server that holds a file and answers that it is overloaded, with HTTP 429 or 503 |
| `53100` | `disk_full` | A file cannot be written because the disk is full |
| `53200` | `out_of_memory` | A query needs more memory than `memory_limit` allows: `failed to allocate data of size 256.0 KiB (12.2 MiB/9.5 MiB used)` |
| `53300` | `too_many_connections` | A login goes over a connection limit: `too many connections for role "r"` |
| `53400` | `configuration_limit_exceeded` | An AI function goes over a quota of its query: `ai_classify: query exceeded sdb_ai_max_api_calls_per_query (1)`. Also a query that needs more space for its temporary files than `max_temp_directory_size` allows |

### Class 54: Program limit exceeded

| Code | Name | Raised when |
| --- | --- | --- |
| `54000` | `program_limit_exceeded` | A value or a result goes over a fixed [limit](./limits.md): `number of array dimensions (7) exceeds the maximum allowed (6)` |
| `54001` | `statement_too_complex` | A statement nests deeper than the stack allows: `stack depth limit exceeded` |
| `54011` | `too_many_columns` | `PIVOT` makes more columns than `pivot_limit` allows: `Pivot column limit of 100000 exceeded. Use SET pivot_limit=X to increase the limit.` |
| `54023` | `too_many_arguments` | An operator signature in a `regoperator` cast has more than two argument types: `too many arguments` |

### Class 55: Object not in prerequisite state

| Code | Name | Raised when |
| --- | --- | --- |
| `55000` | `object_not_in_prerequisite_state` | An object is not ready for the statement: `lastval is not yet defined in this session` |
| `55006` | `object_in_use` | The statement would change an object in use: `cannot drop the currently open database` |
| `55P02` | `cant_change_runtime_param` | A setting cannot change: `parameter "client_encoding" cannot be changed from "UTF8" to "LATIN1"` |
| `55P03` | `lock_not_available` | Another process holds the lock of a file that the server opens: `Could not set lock on file "/data/x.db"` |

### Class 57: Operator intervention

| Code | Name | Raised when |
| --- | --- | --- |
| `57014` | `query_canceled` | A statement is canceled: `canceling statement due to statement timeout`, or `canceling statement due to user request` after `pg_cancel_backend` |
| `57P01` | `admin_shutdown` | A session is ended by `pg_terminate_backend`, or by the server when it shuts down: `terminating connection due to administrator command`. The connection closes after it |
| `57P03` | `cannot_connect_now` | A login arrives while the server shuts down: `the database system is shutting down` |

### Class 58: System error

| Code | Name | Raised when |
| --- | --- | --- |
| `58000` | `system_error` | `sdb_stack_trace()` cannot signal a thread of the server |
| `58030` | `io_error` | A file operation fails for another reason, such as an error of the disk: `Could not write file "/data/out.csv": Input/output error` |
| `58P01` | `undefined_file` | A file or its folder does not exist: `Cannot open file "/data/out.csv": No such file or directory`, or `HTTP GET error on 'http://host/x.csv' (HTTP 404 Not Found)`. Also a pattern that matches no file: `No files found that match the pattern "/data/*.csv"` |
| `58P02` | `duplicate_file` | A file to create exists already: `Cannot create file "s3://bucket/x.parquet": File exists` |
| `58P03` | `file_name_too_long` | A file name is longer than the file system allows: `File name too long` |

### Class F0: Configuration file error

| Code | Name | Raised when |
| --- | --- | --- |
| `F0000` | `config_file_error` | A file that a text search dictionary names does not exist: `File "/data/stop.txt" referenced by option "stopwords_path" does not exist` |

### Class HV: Foreign data wrapper error

| Code | Name | Raised when |
| --- | --- | --- |
| `HV000` | `fdw_error` | ClickHouse refuses a statement with an error that has no other code in this list. The message starts with `ClickHouse error` and has the code ClickHouse gives it. Also a server that holds a file, or an Iceberg catalog, answers with an HTTP status that has no other code in this list: `HTTP GET error on 'http://host/x.csv' (HTTP 500 Internal Server Error)` |
| `HV00D` | `fdw_invalid_option_name` | `CREATE SERVER`, `ALTER SERVER` or `ATTACH` gives an option that the connector does not know: `invalid option "bogus"` |
| `HV00J` | `fdw_option_name_not_found` | An option that the connector needs is missing: `option "path" is required for server "archive"` |

### Class P0: PL/pgSQL error

| Code | Name | Raised when |
| --- | --- | --- |
| `P0001` | `raise_exception` | A `MERGE` with `THEN ERROR` meets a row: `Merge error condition WHEN MATCHED: found a match` |

### Class XX: Internal error

| Code | Name | Raised when |
| --- | --- | --- |
| `XX000` | `internal_error` | The server meets a state it does not expect. Report it with the statement that raised it and the stack trace, which are both in the [log](../operate/logging.md#log-level) |
| `XX001` | `data_corrupted` | A file of the server, such as its write-ahead log, is damaged |
| `XX002` | `index_corrupted` | A file of a table or an index is damaged, for example when a stored list ends past its last element |

## Differences from PostgreSQL

Many messages differ from PostgreSQL's, so an error handler checks the code. These errors also get another code than in PostgreSQL:

| Error | SereneDB | PostgreSQL |
| --- | --- | --- |
| A type with two equal labels in `CREATE TYPE ... AS ENUM` | `42710` | `23505` |
| `COPY` with a format that does not exist, or `SET ROLE` to a role that does not | `42704` | `22023` |
| A name in a schema that does not exist, as in `DROP TABLE no_such_schema.t` | The code of what it names, such as `42P01` or `42883` | `3F000` |
| A table the role [cannot see](../operate/security/privileges.md#what-other-roles-can-see), because it holds no privilege on it | `42P01`, as for a table that does not exist | `42501` |

The [compatibility overview](./postgresql-compatibility/index.md) and the pages it links describe the other differences from PostgreSQL.
