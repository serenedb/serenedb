---
redirect_from:
    - /docs/compatibility/core-sql-compatibility
title: "PostgreSQL SQL support and differences"
sidebar_label: SQL support
description: "Check which PostgreSQL statements, operators and functions SereneDB supports, and where its behavior differs from PostgreSQL."
split: headings
sidebar_position: 1
---

# SQL Support

import SqlLogicTest from "@site/src/components/SqlLogicTest";

SereneDB implements the SQL dialect of PostgreSQL. Not every PostgreSQL statement parses, and not all underlying functionality is implemented. Among the statements that fail to parse are:

- `SAVEPOINT`
- `SELECT ... FOR UPDATE` and `FETCH FIRST ... WITH TIES`
- `CREATE EXTENSION` and `CREATE MATERIALIZED VIEW`
- `CREATE UNLOGGED TABLE`
- `DO`

SQL-language functions work. A function with `LANGUAGE plpgsql` fails with `language "plpgsql" is not supported`. `LISTEN`, `NOTIFY` and `CREATE PUBLICATION` parse and answer that they are not supported. `UNLISTEN` succeeds, as no session listens to anything. Extensions are built in: there is no `INSTALL` or `LOAD`, and none of them needs loading.

This page gives a non-exhaustive overview of supported core SQL functionality, followed by the [behavioral differences](#behavioral-differences-from-postgresql) where SereneDB intentionally diverges from PostgreSQL.

For PostgreSQL-specific functionality such as system table support, see the [System Table Compatibility](../system-catalogs/pg-catalog.md) page.

## Data Definition

### Table Creation & Deletion
| Feature                 | Support State | Details                                                      |
|-------------------------|---------------|--------------------------------------------------------------|
| CREATE TABLE            | Yes           |   |
| DROP TABLE              | Yes           |     |
| Default Values          | Yes           |   |
| GENERATED               | Yes           |  |
| Identity Columns        | Yes           | `GENERATED ... AS IDENTITY` with its options, `OVERRIDING` and the forms of `ALTER TABLE`; see [Identity Columns](../sql/statements/create-table.md#identity-columns) |
| Check Constraints       | Yes           |   |
| Not-Null Constraints    | Yes           |   |
| Unique Constraints      | Yes           |   |
| Primary Keys            | Yes           |   |
| Foreign Keys            | Yes           | Enforced; referential actions such as `ON DELETE CASCADE` are not supported |
| Deferrable Constraints  | Yes           | [`DEFERRABLE`, `INITIALLY DEFERRED`](../sql/constraints.md#deferred-checking) and `SET CONSTRAINTS` for primary keys, unique constraints and foreign keys |
| Named Constraints       | Yes           |  |
| Exclusion Constraints   | No            | `EXCLUDE` in `CREATE TABLE` or `ALTER TABLE ... ADD CONSTRAINT` is a syntax error |
| System Columns          | Partial       | Every table has `tableoid`, `ctid`, `xmin`, `xmax`, `cmin` and `cmax`. `ctid` identifies a row and orders rows by their position, but its block and offset don't name storage pages, and the row a `ctid` names can move after an `UPDATE`, a commit, a compaction or an index build (see [Row IDs](../sql/select/index.md#row-ids)). `xmin`, `xmax`, `cmin` and `cmax` are always `0`. |

### Table Modification (ALTER TABLE)
| Feature            | Support State | Details                                                      |
|--------------------|---------------|--------------------------------------------------------------|
| Several actions    | Yes           | `ALTER TABLE t ADD COLUMN ..., DROP COLUMN ...` changes the table once |
| ADD COLUMN         | Yes           |  |
| DROP COLUMN        | Yes           |  |
| ADD CHECK          | Yes           |                                                              |
| ADD CONSTRAINT     | Yes           | `CHECK`, `UNIQUE`, `PRIMARY KEY` and `FOREIGN KEY` constraints; `NOT VALID` for `CHECK` and `FOREIGN KEY` |
| ADD FOREIGN KEY    | Yes           |  |
| ALTER CONSTRAINT   | Yes           | When a foreign key is checked |
| VALIDATE CONSTRAINT | Yes          |  |
| DROP CONSTRAINT    | Yes           |                                                              |
| ALTER COLUMN       | Yes           | `TYPE`, `SET`/`DROP DEFAULT` and `SET`/`DROP NOT NULL` |
| SET DEFAULT        | Yes           |                                                              |
| DROP DEFAULT       | Yes           |                                                              |
| COLUMN TYPE        | Yes           | Not on a generated column, a column that a generated column reads or a column of `SORTED BY` |
| RENAME COLUMN      | Yes           |  |
| RENAME TO          | Yes           |  |
| SET SCHEMA         | Yes           | Moves a table with its indexes and owned sequences, and with `ALTER VIEW`, `ALTER SEQUENCE`, `ALTER TYPE`, `ALTER FUNCTION` and `ALTER TEXT SEARCH DICTIONARY` a view, sequence, type, function or dictionary; what uses the entry follows it |

### Privileges
| Feature               | Support State | Details                                                      |
|-----------------------|---------------|--------------------------------------------------------------|
| CREATE ROLE           | Yes           | See [Database Roles](../../operate/security/roles.md) |
| OWNER TO              | Yes           | Tables, views, sequences, schemas, types, functions and procedures, databases, text search dictionaries, subscriptions, jobs, foreign servers; see [Ownership](../../operate/security/privileges.md#ownership) |
| ALTER ROLE            | Yes           | Attributes, passwords, `VALID UNTIL`, `RENAME TO` |
| GRANT                 | Partial       | Privileges and role membership, incl. column grants; no grants on settings, languages or large objects; see [Privileges](../../operate/security/privileges.md) |
| REVOKE                | Partial       | Incl. `GRANT OPTION FOR`; for the objects `GRANT` takes |
| SET ROLE              | Yes           | Enforced; membership required for non-superusers |
| INHERIT               | Yes           | `INHERIT`/`NOINHERIT` attributes enforced |
| ALTER DEFAULT PRIVILEGES | Yes        | Applied to the objects the role creates afterwards, in the whole database or in one schema |
| REASSIGN OWNED        | Yes           | Objects in the current database, its subscriptions included, databases and tablespaces; see [Dropping roles](../../operate/security/roles.md#dropping-roles) |
| DROP OWNED            | Yes           | Objects in the current database; privileges in it and on databases and tablespaces; see [Dropping roles](../../operate/security/roles.md#dropping-roles) |
| Row Security Policies | No            | `CREATE POLICY`, `ALTER POLICY`, `DROP POLICY` and `ALTER TABLE ... ROW LEVEL SECURITY` fail with `row-level security is not supported` |

### Indexes
| Feature                 | Support State | Details                                                     |
|-------------------------|---------------|-------------------------------------------------------------|
| CREATE INDEX            | Yes           |  |
| GIN                     | No            |                                                             |
| BRIN                    | No            |                                                             |
| Multicolumn Indexes     | Yes           |  |
| Ordered Indexes         | Yes           |  |
| Unique Indexes          | Yes           |                                                    |
| Indexes on Expressions  | Yes           |                                                    |
| Partial Indexes         | Yes           | [Indexes](../sql/statements/create-index.md#partial-indexes), `UNIQUE` ones too, honor `WHERE` |
| INCLUDE                 | Yes           | [Indexes](../sql/statements/create-index.md#include-columns) store `INCLUDE` columns, with or without `USING inverted`; a `UNIQUE` index is unique on its key columns alone, as in PostgreSQL |

### Misc
| Feature                    | Support State | Details                                         |
|----------------------------|---------------|-------------------------------------------------|
| CREATE SCHEMA              | Partial       | [`CREATE SCHEMA`](../sql/statements/create-schema.md) takes no `CREATE` or `GRANT` statements after the name; it adds `OR REPLACE` |
| DROP SCHEMA                | Yes           |      |
| search_path                | Yes           |              |
| Table Inheritance          | No            | `ONLY` before a table name is accepted: there are no child tables that it could leave out |
| Table Partitioning         | No            |                                                                |
| Foreign Data Wrappers      | Partial       | Built-in wrappers for [`CREATE SERVER`](../sql/statements/create-server.md), with `GRANT USAGE ON FOREIGN DATA WRAPPER`; no `CREATE FOREIGN DATA WRAPPER`, user mappings or foreign tables |
| Views                      | Partial       | [Views](../sql/statements/create-view.md) are read-only, so `WITH CHECK OPTION` is not supported; a view with `SELECT *` also returns the columns the table gets later |
| Databases                  | Yes           |  |
| Scheduled Jobs             | Yes           | SereneDB extension, not PostgreSQL syntax: [`CREATE JOB`](../sql/statements/create-job.md) |
| Functions & Procedures     | Yes           |  |
| Custom Types               | Yes           |                                                 |
| Triggers                   | Partial       | The body of `CREATE TRIGGER` is one `INSERT`, `UPDATE`, `DELETE` or `MERGE` statement, which reads the row through `NEW` and `OLD` and the statement's rows through `REFERENCING NEW TABLE` and `OLD TABLE`; `EXECUTE FUNCTION`, `INSTEAD OF` and triggers on views are not supported. A table has either `FOR EACH ROW` or `FOR EACH STATEMENT` triggers for an event, not both. `FOR EACH ROW` triggers are `AFTER INSERT` or `AFTER DELETE`, on tables without generated columns. Their body can't be an `UPDATE`, and a statement that fires them can't be a `MERGE` or have `ON CONFLICT` or `RETURNING`. `INSERT ... ON CONFLICT DO UPDATE` fires the statement triggers of `INSERT` and of `UPDATE`, and `MERGE` those of its actions. Transition tables don't work with `DO UPDATE` and with a `MERGE` that has several kinds of actions, and `OLD TABLE` not with an `UPDATE` of a `MERGE`. The body of an `AFTER ... FOR EACH STATEMENT` trigger reads its table as it was before the statement, where PostgreSQL's sees the rows the statement wrote; its transition tables hold them. |
| Prepared Statements        | Yes           |                                                 |
| Cursors                    | Yes           | [`DECLARE`, `FETCH`, `MOVE` and `CLOSE`](../sql/statements/cursors.md) in every direction and `WITH HOLD`; a cursor needs `SCROLL` to go back once it has returned rows, and `WHERE CURRENT OF` is not supported |
| Advisory Locks             | No            |                                                 |
| LOCK TABLE                 | Partial       | `LOCK TABLE ... IN ACCESS SHARE MODE` in a `REPEATABLE READ` transaction, as [`pg_dump`](../../operate/backup.md#pg_dump) runs it: the transaction reads the tables as they were when it began, whatever other sessions drop or alter. The other modes are not supported, because [a transaction never waits for another one](#conflicts-are-errors-not-waits) |
| CLUSTER                    | No            | A table keeps no order by an index. [`CREATE TABLE ... SORTED BY`](../sql/statements/create-table.md) keeps its rows in the order of a key |

## Data Manipulation
| Feature      | Support State | Details        |
|--------------|---------------|----------------|
| INSERT       | Yes           |    |
| UPDATE       | Yes           |    |
| DELETE       | Yes           |    |
| MERGE        | Yes           | [`MERGE INTO`](../sql/statements/merge-into.md) |
| TRUNCATE     | Yes          |  |
| RETURNING    | Partial       | On a table with statement triggers, it reads the written row alone |
| COPY FROM    | Yes           |      |
| COPY TO      | Yes           |      |
| ON CONFLICT  | Partial       | [Targets](../sql/statements/insert.md#defining-a-conflict-target) are columns, expressions, the predicate of a partial index and the name of a constraint. The condition after a target has to contain the predicate of an index as it is written |

<a id="exploiting-functional-dependencies-for-group-by"></a>
<a id="group-by-and-primary-keys"></a>

## Queries
| Feature                    | Support State | Details        |
|----------------------------|---------------|----------------|
| Table & View References    | Yes           |                |
| Inner Joins                | Yes           |  |
| Outer Joins                | Yes           |  |
| Semijoins                  | Yes           |  |
| Antijoins                  | Yes           |                |
| Table Functions            | Yes           | |
| Column Definition Lists    | No            |                |
| Lateral Subqueries         | Yes           |                |
| User-Specified Aliases     | Yes           |                |
| GROUP BY                   | Yes           | With the [primary key](../sql/select/index.md#group-by-and-primary-keys) of a table in it, the other columns of the table can be read too |
| HAVING                     | Yes           |  |
| GROUPING SETS              | Yes           |                |
| CUBE                       | Yes           |                |
| ROLLUP                     | Yes           |                |
| WINDOW Functions           | Yes           |  |
| WITH                       | Yes           |  |
| WITH RECURSIVE             | Yes           |                |
| UNION                      | Yes           |                |
| UNION ALL                  | Yes           |                |
| INTERSECT                  | Yes           |                |
| INTERSECT ALL              | Yes           |                |
| EXCEPT                     | Yes           |                |
| EXCEPT ALL                 | Yes           |                |
| ORDER BY                   | Yes           |                |
| LIMIT                      | Yes           |                |
| OFFSET                     | Yes           |                |
| Table Generating Function  | Yes           |                |

## Data Types 

### Types

[Data Type Compatibility](./data-types.md) lists every PostgreSQL type and how SereneDB supports it.

### Operators & Functions

#### Logical
| Feature | Support State | Details |
|---------|---------------|---------|
| AND     | Yes           |         |
| OR      | Yes           |         |
| NOT     | Yes           |         |

#### Comparison
| Feature         | Support State | Details |
|-----------------|---------------|---------|
| \<               | Yes           |         |
| >               | Yes           |         |
| \<=              | Yes           |         |
| >=              | Yes           |         |
| =               | Yes           |         |
| \<>              | Yes           |         |
| !=              | Yes           |         |
| BETWEEN         | Yes           |         |
| NOT BETWEEN     | Yes           |         |
| IS DISTINCT     | Yes           |         |
| IS NOT DISTINCT | Yes           |         |
| IS NULL         | Yes           |         |
| IS NOT NULL     | Yes           |         |
| IS TRUE         | Yes           |         |
| IS NOT TRUE     | Yes           |         |
| IS FALSE        | Yes           |         |
| IS NOT FALSE    | Yes           |         |
| IS UNKNOWN      | Yes           |         |
| IS NOT UNKNOWN  | Yes           |         |

#### Mathematical
| Feature          | Support State | Details                                                                 |
|------------------|---------------|-------------------------------------------------------------------------|
| +                | Yes           |                                                                         |
| -                | Yes           |                                                                         |
| *                | Yes           |                                                                         |
| /                | Yes           | On `numeric`, returns `double precision`                                |
| %                | Yes           |                                                                         |
| ^                | Yes           | On `numeric`, returns `double precision`                                |
| |/               | Yes            |                                                                         |
| ||/              | Yes            |                                                                         |
| @                | Yes           |                                                                         |
| &                | Yes           |                                                                         |
| |                | Yes            |                                                                         |
| #                | Yes           |                                                                         |
| ~                | Yes           |                                                                         |
| \<\<             | Yes           |                                                                         |
| >>               | Yes           |                                                                         |
| abs              | Yes           |                                                                         |
| cbrt             | Yes           |                                                                         |
| ceil             | Yes           |                                                                         |
| degrees          | Yes           |                                                                         |
| div              | Yes           |                                                                         |
| erf              | Yes           |                                                                         |
| erfc             | Yes           |                                                                         |
| exp              | Yes           | On `numeric`, returns `double precision`                                |
| factorial        | Yes           |                                                                         |
| floor            | Yes           |                                                                         |
| gcd              | Yes           |                                                                         |
| lcm              | Yes           |                                                                         |
| ln               | Yes           | On `numeric`, returns `double precision`                                |
| log              | Yes           | On `numeric`, returns `double precision`                                |
| log10            | Yes           | On `numeric`, returns `double precision`                                |
| min_scale        | Yes           |                                                                         |
| mod              | Yes           |                                                                         |
| pi               | Yes           |                                                                         |
| power            | Yes           | On `numeric`, returns `double precision`                                |
| radians          | Yes           |                                                                         |
| round            | Yes           |                                                                         |
| scale            | Yes           | The scale of the column type: `numeric` without a scale has ten fractional digits |
| sign             | Yes           | Returns `smallint`                                                      |
| sqrt             | Yes           | On `numeric`, returns `double precision`                                |
| trim_scale       | Partial       | Trims a constant; a column's value keeps the scale of its type          |
| trunc            | Yes           |                                                                         |
| width_bucket     | Yes           |                                                                         |
| random           | Partial       | The bounds of `random(min, max)` are integers, not `numeric`            |
| random_normal    | Yes           |                                                                         |
| setseed          | Yes           |                                                                         |
| acos             | Yes           |                                                                         |
| acosd            | Yes           |                                                                         |
| asin             | Yes           |                                                                         |
| asind            | Yes           |                                                                         |
| atan             | Yes           |                                                                         |
| atand            | Yes           |                                                                         |
| atan2            | Yes           |                                                                         |
| atan2d           | Yes           |                                                                         |
| cos              | Yes           |                                                                         |
| cosd             | Yes           |                                                                         |
| cot              | Yes           |                                                                         |
| cotd             | Yes           |                                                                         |
| sin              | Yes           |                                                                         |
| sind             | Yes           |                                                                         |
| tan              | Yes           |                                                                         |
| tand             | Yes           |                                                                         |
| sinh             | Yes           |                                                                         |
| cosh             | Yes           |                                                                         |
| tanh             | Yes           |                                                                         |
| asinh            | Yes           |                                                                         |
| acosh            | Yes           |                                                                         |
| atanh            | Yes           |                                                                         |

#### Text
| Feature             | Support State | Details                                                    |
|---------------------|---------------|------------------------------------------------------------|
| \|\|                | Yes           |                                                            |
| btrim               | Yes           | Without characters to remove, also removes Unicode space separators such as the no-break space; PostgreSQL removes only spaces |
| bit_length          | Yes           |                                                            |
| char_length         | Yes           |                                                            |
| lower               | Yes           |                                                            |
| lpad                | Yes           |                                                            |
| ltrim               | Yes           | Same as `btrim`                                            |
| normalize           | Yes           |                                                            |
| is_normalized       | Yes           |                                                            |
| octet_length        | Yes           |                                                            |
| overlay             | Yes           |                                                            |
| position            | Yes           |                                                            |
| rpad                | Yes           |                                                            |
| rtrim               | Yes           | Same as `btrim`                                            |
| substring           | Yes           |                                                            |
| trim                | Yes           | Same as `btrim`                                            |
| upper               | Yes           |                                                            |
| ^@                  | Yes           |                                                            |
| ascii               | Yes           |                                                            |
| casefold            | Yes           |                                                            |
| chr                 | Yes           |                                                            |
| concat              | Yes           |                                                            |
| concat_ws           | Yes           |                                                            |
| format              | Yes           |                                                            |
| initcap             | Yes           |                                                            |
| left                | Yes           |                                                            |
| length              | Yes           |                                                            |
| md5                 | Yes           |                                                            |
| parse_ident         | Yes           |                                                            |
| quote_ident         | Yes           |                                                            |
| quote_literal       | Yes           |                                                            |
| quote_nullable      | Yes           |                                                            |
| repeat              | Yes           |                                                            |
| replace             | Yes           |                                                            |
| reverse             | Yes           |                                                            |
| right               | Yes           |                                                            |
| split_part          | Yes           |                                                            |
| starts_with         | Yes           |                                                            |
| string_to_array     | Yes           |                                                            |
| string_to_table     | Yes           |                                                            |
| strpos              | Yes           |                                                            |
| substr              | Yes           |                                                            |
| to_ascii            | No            |                                                            |
| to_hex              | Yes           |                                                            |
| translate           | Yes           |                                                            |
| unistr              | Yes           |                                                            |

#### Bytea
| Feature        | Support State | Details                   |
|----------------|---------------|---------------------------|
| \|\|           | Yes           |                           |
| bit_length     | Yes           |                           |
| btrim          | Yes           |                           |
| ltrim          | Yes           |                           |
| octet_length   | Yes           |                           |
| overlay        | Yes           |                           |
| position       | Yes           |                           |
| rtrim          | Yes           |                           |
| substring      | Yes           |                           |
| trim           | Yes           |                           |
| bit_count      | Yes           |                           |
| crc32          | Yes           |                           |
| crc32c         | Yes           |                           |
| get_bit        | Yes           |                           |
| get_byte       | Yes           |                           |
| length         | Yes           |                           |
| md5            | Yes           |                           |
| set_bit        | Yes           |                           |
| set_byte       | Yes           |                           |
| sha224         | Yes           |                           |
| sha256         | Yes           | For a text it returns the hash as hex text; cast the text to `bytea`. |
| sha384         | Yes           |                           |
| sha512         | Yes           |                           |
| substr         | Yes           |                           |
| convert        | No            |                           |
| convert_from   | Partial       | Converts from `UTF8`, `SQL_ASCII` and `LATIN1`; any other valid encoding raises `default conversion function ... does not exist` |
| convert_to     | Partial       | Converts to `UTF8`, `SQL_ASCII` and `LATIN1`; any other valid encoding raises `default conversion function ... does not exist` |
| encode         | Partial       | Format names are case-sensitive: `'Base64'` is refused |
| decode         | Partial       | No `escape` format, `hex` refuses whitespace between bytes, and format names are case-sensitive |

#### Bit
| Feature       | Support State | Details |
|---------------|---------------|---------|
| \|\|          | Partial       | Returns `text`: `B'10' \|\| B'01'` is the text `1001` |
| &             | Yes           |         |
| \|            | Yes           |         |
| #             | Yes           |         |
| ~             | Yes           |         |
| \<\<          | Yes           |         |
| >>            | Yes           |         |
| bit_count     | Yes           |         |
| bit_length    | Yes           |         |
| length        | Yes           |         |
| octet_length  | Yes           |         |
| overlay       | Yes           |         |
| position      | Yes           |         |
| substring     | Yes           |         |
| get_bit       | Yes           |         |
| set_bit       | Yes           |         |

#### Pattern Matching
| Feature                   | Support State | Details                                             |
|---------------------------|---------------|-----------------------------------------------------|
| LIKE                      | Yes           |                                                     |
| SIMILAR TO                | Yes           |                                                     |
| regexp_count              | Yes           |                                                     |
| regexp_instr              | Yes           |                                                     |
| regexp_like               | Yes           |                                                     |
| regexp_match              | Yes           |                                                     |
| regexp_matches            | Partial       | Returns `BOOLEAN`, as `regexp_like` does             |
| regexp_replace            | Yes           |                                                     |
| regexp_split_to_array     | Yes           |                                                     |
| regexp_split_to_table     | Yes           |                          |
| regexp_substr             | Yes           |                                                     |

#### Data Type Formatting
| Feature       | Support State | Details                |
|---------------|---------------|------------------------|
| to_char       | Yes           | `TZ` prints the UTC offset for zones other than UTC and GMT |
| to_date       | Yes           |                        |
| to_number     | Yes           | The scale of the result is fixed per query |
| to_timestamp  | Yes           | `TZ` input recognizes UTC, GMT and numeric offsets |

#### Date/Time
| Feature                | Support State | Details                  |
|------------------------|---------------|--------------------------|
| +                      | Partial       | Adding an interval with a negative part to a `TIMESTAMPTZ` applies the time before the months and days, so near the end of a month the result can differ by a day |
| -                      | Partial       | Subtracting an interval from a `TIMESTAMPTZ` applies the time before the months and days, so near the end of a month the result can differ by a day. The difference of two timestamps fails when one of them is infinite |
| *                      | Yes           |                          |
| /                      | Yes           |                          |
| age                    | Yes           | Also `mxid_age`. The id `0`, which `datfrozenxid` and the like hold, has the age 0 and not 2147483647: nothing has to be frozen here |
| clock_timestamp        | Yes           |                          |
| pg_sleep_for           | Yes           | Also `pg_sleep_until`    |
| current_date           | Yes           |                          |
| current_time           | Yes           |                          |
| current_timestamp      | Yes           |                          |
| date_add               | Yes           | Also possible with +     |
| date_bin               | Yes           |                          |
| date_part              | Yes           | Returns `bigint` for every part but `epoch` and `julian`, where PostgreSQL returns `double precision`: `second` is whole seconds, so `date_part('second', TIMESTAMP '2020-01-01 12:00:00.5')` is `0`, not `0.5` |
| date_subtract          | Yes           |                          |
| date_trunc             | Yes           |                          |
| extract                | Yes           | `pg_catalog.extract(field, source)` returns `numeric`. An infinite source gives `NULL` where PostgreSQL gives `Infinity`, `julian` of a timestamp has 20 fractional digits, and a field that is not a constant gives six fractional digits |
| isfinite               | Yes           |                          |
| justify_days           | Yes           |                          |
| justify_hours          | Yes           |                          |
| justify_interval       | Yes           |                          |
| localtime              | Yes           |                          |
| localtimestamp         | Yes           |                          |
| make_date              | Yes           | The year 0 is 1 BC, where PostgreSQL gives an error |
| make_interval          | Yes           |                          |
| make_time              | Yes           |                          |
| make_timestamp         | Yes           |                          |
| make_timestamptz       | Yes           | With time zone name      |
| now                    | Yes           |                          |
| statement_timestamp    | Yes           |                          |
| timeofday              | Partial       | A time zone other than UTC is written as its offset, such as `+01`, instead of an abbreviation such as `CET` |
| timestamp              | Yes           | Also `timestamptz`: the casts as functions, and `timestamp(value, precision)` rounds to the precision |
| transaction_timestamp  | Yes           |                          |
| to_timestamp           | Yes               |                          |
| OVERLAPS               | Yes           |                          |
| EXTRACT                | Yes           | `EXTRACT(field FROM source)` calls `date_part` and returns its types, where PostgreSQL returns `numeric`, and its column is named `date_part`. `pg_catalog.extract(field, source)` returns PostgreSQL's `numeric`, the fraction of seconds included |

#### Enum
| Feature      | Support State | Details |
|--------------|---------------|---------|
| enum_first   | Partial       | Returns `text` |
| enum_last    | Partial       | Returns `text` |
| enum_range   | Partial       | Returns `text[]` |
| ALTER TYPE ... ADD VALUE | Yes | A value `BEFORE` or `AFTER` another one rewrites the columns of the type. See [Changing Values](../sql/types/enum.md#changing-values) |
| ALTER TYPE ... RENAME VALUE | Yes | Fails while an index or a stored generated column holds the text of the values |

#### Geometric

An operator with a string literal on one side, as in `point '(1,2)' <-> '(3,4)'`, is an error when the operator takes several types on that side: cast the literal, as in `point '(1,2)' <-> point '(3,4)'`. For spatial data, SereneDB also has a `GEOMETRY` and a `GEOGRAPHY` type and `ST_*` functions: see [Spatial Functions](../sql/functions/geometry.md), the [GEOMETRY type](../sql/types/geometry.md) and the [GEOGRAPHY type](../sql/types/geography.md).

| Feature        | Support State | Details |
|----------------|---------------|---------|
| +              | Yes           |         |
| -              | Yes           |         |
| *              | Yes           |         |
| /              | Yes           |         |
| @-@            | Yes           |         |
| @@             | Yes           |         |
| #              | Yes           |         |
| ##             | Yes           |         |
| \<->           | Yes           |         |
| @>             | Yes           |         |
| \<@            | Yes           |         |
| &&             | Yes           |         |
| \<\<           | Yes           |         |
| >>             | Yes           |         |
| &\<            | Yes           |         |
| &>             | Yes           |         |
| \<\<\|         | Yes           |         |
| \|>>           | Yes           |         |
| &\<\|          | Yes           |         |
| \|&>           | Yes           |         |
| \<^            | Yes           |         |
| >^             | Yes           |         |
| ?#             | Yes           |         |
| ?-             | Partial       | Between two values only: a leading `?` is a parameter, so `?- x` is written `line_horizontal(x)` or `lseg_horizontal(x)` |
| ?\|            | Yes           | A `?` parameter followed by `\|` reads as this operator, so a parameter's bitwise or is written `$1 \| x` or `(?) \| x` |
| ?-\|           | Yes           |         |
| ?\|\|          | Yes           |         |
| ~=             | Yes           |         |
| area           | Yes           |         |
| center         | Yes           |         |
| diagonal       | Yes           |         |
| diameter       | Yes           |         |
| height         | Yes           |         |
| isclosed       | Yes           |         |
| isopen         | Yes           |         |
| length         | Yes           |         |
| npoints        | Yes           |         |
| pclose         | Yes           |         |
| popen          | Yes           |         |
| radius         | Yes           |         |
| slope          | Yes           |         |
| width          | Yes           |         |
| box            | Yes           |         |
| bound_box      | Yes           |         |
| circle         | Yes           |         |
| line           | Yes           |         |
| lseg           | Yes           |         |
| path           | Yes           |         |
| point          | Yes           |         |
| polygon        | Yes           |         |

#### Network
| Feature            | Support State | Details |
|--------------------|---------------|---------|
| \<\<               | Yes           |         |
| \<\<=              | Yes           |         |
| >>                 | Yes           |         |
| \>\>=              | Yes           |         |
| &&                 | Yes           |         |
| ~                  | Yes           |         |
| &                  | Yes           |         |
| \|                 | Yes           |         |
| +                  | Yes           |         |
| -                  | Yes           |         |
| abbrev             | Yes           |         |
| broadcast          | Yes           |         |
| family             | Yes           |         |
| host               | Yes           |         |
| hostmask           | Yes           |         |
| inet_merge         | Yes           |         |
| inet_same_family   | Yes           |         |
| masklen            | Yes           |         |
| netmask            | Yes           |         |
| network            | Yes           |         |
| set_masklen        | Yes           |         |
| text               | No            |         |

#### Text Search

[Move PostgreSQL full-text search to SereneDB](../../get-started/migration/postgresql-full-text-search.md) shows how to replace `tsvector` columns and the functions on them.

| Feature                  | Support State | Details |
|--------------------------|---------------|---------|
| @@                       | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| \|\|                     | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| &&                       | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| !!                       | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| \<->                     | No            | Use [`##`](../sql/functions/search/full-text.md#a--b-phrase) |
| @>                       | No            |         |
| \<@                      | No            |         |
| array_to_tsvector        | No            |         |
| get_current_ts_config    | No            |         |
| length                   | No            |         |
| numnode                  | No            |         |
| plainto_tsquery          | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| phraseto_tsquery         | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| websearch_to_tsquery     | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| querytree                | No            |         |
| setweight                | No            | Use a [boost](../sql/functions/search/full-text.md#a--factor-boost) in the query |
| strip                    | No            |         |
| to_tsquery               | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| to_tsvector              | No            | Use a [text search dictionary](../sql/statements/create-text-search-dictionary/index.md) in an inverted index |
| json(b)_to_tsvector      | No            |         |
| ts_delete                | No            |         |
| ts_filter                | No            |         |
| ts_headline              | No            | Use [`ts_highlight`](../sql/functions/search/highlighting.md#ts_highlight) |
| ts_rank                  | No            | Use [`BM25`](../sql/functions/search/scoring.md#bm25) |
| ts_rank_cd               | No            | Use [`BM25`](../sql/functions/search/scoring.md#bm25) |
| ts_rewrite               | No            |         |
| tsquery_phrase           | Yes           | [SereneDB full-text search](../../search/recipes/index.md) (inverted index), not PG tsvector/tsquery |
| tsvector_to_array        | No            |         |
| unnest                   | No            |         |
| ts_debug                 | No            | Use [`ts_lexize`](../sql/functions/search/full-text.md#ts_lexize) |
| ts_lexize                | Yes           | SereneDB extension: works with [CREATE TEXT SEARCH DICTIONARY](../sql/statements/create-text-search-dictionary/index.md) |
| ts_parse                 | No            |         |
| ts_token_type            | No            |         |
| ts_stat                  | No            | Use [`ts_dict_agg`](../sql/functions/search/term-dictionary.md#ts_dict_agg) |

#### UUID
| Feature                  | Support State | Details |
|--------------------------|---------------|---------|
| get_random_uuid          | Yes           |         |
| uuid_extract_timestamp   | Yes           |         |
| uuid_extract_version     | Yes           |         |

#### XML
| Feature               | Support State | Details |
|-----------------------|---------------|---------|
| xmltext               | Yes           |         |
| xmlcomment            | Yes           |         |
| xmlconcat             | Yes           |         |
| xmlelement            | No            |         |
| xmlforest             | No            |         |
| xmlpi                 | No            |         |
| xmlroot               | No            |         |
| xmlagg                | Yes           |         |
| `IS DOCUMENT`         | Yes           |         |
| `IS NOT DOCUMENT`     | Yes           |         |
| XMLEXISTS             | No            |         |
| xml_is_well_formed    | Yes           | Also `xml_is_well_formed_document` and `xml_is_well_formed_content` |
| xpath                 | Yes           |         |
| xpath_exists          | Yes           |         |
| XMLTABLE              | No            |         |

#### JSON

Most of the PostgreSQL `json` functions below are supported. SereneDB also provides JSON access through the [`JSON` column type](../sql/types/json.md) and SereneDB-style functions -- `json_extract`, `json_extract_string`, `json_keys`, `json_type`, `json_valid` and more (see [JSON Functions](../sql/functions/json.md)). The PostgreSQL accessor operators `->`, `->>`, `#>` and `#>>` are supported.

The `jsonb` type is a `json` value that keeps its text as written (see [`jsonb`](./data-types.md)); the `jsonb_*` functions and the `jsonb`-only operators are unavailable. A query parameter a client sends as `jsonb` is read as `JSON`.

| Feature | Support State | Details |
|---|---|---|
| `->` | Yes |  |
| `->>` | Yes |  |
| `#>` | Yes |  |
| `#>>` | Yes |  |
| `@>` | No | Use `json_contains()` |
| `<@` | No | Use `json_contains()` |
| `?` | No | Use `json_exists()` |
| `?\|` | No | Use `json_exists()` |
| `?&` | No | Use `json_exists()` |
| `\|\|` | No | Joins the two texts and returns `text`, which isn't JSON. Use `json_merge_patch()` to merge two objects |
| `-` | No | Use `json_remove()` |
| `#-` | No | Use `json_remove()` with a JSON path, such as `'$.a.b'` |
| `@?` | No | Use `json_exists()` |
| `@@` | No | No JSON-path predicate |
| to_json | Yes |  |
| to_jsonb | Yes | Returns `json`, as `to_json` does |
| array_to_json | Yes |  |
| json_array | Yes |  |
| row_to_json | Yes |  |
| json_build_array | Yes | Same as `json_array()` |
| jsonb_build_array | No |  |
| json_build_object | Yes | Same as `json_object(key, value)` |
| jsonb_build_object | No |  |
| json_object | Partial | Two `text` arguments are one `key, value` pair, as for `json_build_object`: the arrays of `json_object('{a,b}', '{1,2}')` need `::text[]` |
| jsonb_object | No |  |
| `IS JSON` | No | Use `json_valid()` |
| json_array_elements | Yes |  |
| jsonb_array_elements | No |  |
| json_array_elements_text | Yes |  |
| jsonb_array_elements_text | No |  |
| json_array_length | Yes |  |
| jsonb_array_length | No | Use `json_array_length` |
| json_each | Yes |  |
| jsonb_each | No |  |
| json_each_text | Yes |  |
| jsonb_each_text | No |  |
| json_object_keys | Yes |  |
| jsonb_object_keys | No |  |
| json_populate_record | Yes |  |
| jsonb_populate_record | No |  |
| json_populate_recordset | Yes |  |
| jsonb_populate_recordset | No |  |
| json_to_record | No | Use `json_populate_record` |
| jsonb_to_record | No |  |
| json_to_recordset | No | Use `json_populate_recordset` |
| jsonb_to_recordset | No |  |
| jsonb_set | No | Use `json_merge_patch()` to set a key of an object |
| jsonb_set_lax | No |  |
| jsonb_insert | No |  |
| json_strip_nulls | Yes |  |
| jsonb_strip_nulls | No | Use `json_strip_nulls` |
| json_extract_path | Yes |  |
| json_extract_path_text | Yes |  |
| json_path | No | No `jsonpath` type |

#### Sequence Manipulation
| Feature  | Support State | Details |
|----------|---------------|---------|
| nextval  | Yes          |  |
| setval   | Yes          |  |
| currval  | Yes          |  |
| lastval  | Yes           |         |

#### Conditional
| Feature   | Support State | Details |
|-----------|---------------|---------|
| CASE      | Yes           |         |
| COALESCE  | Yes          |  |
| NULLIF    | Yes           |         |
| GREATEST  | Yes           |         |
| LEAST     | Yes           |         |

#### Array
| Feature            | Support State | Details                        |
|-------------------|---------------|--------------------------------|
| @>               | Yes           |                                |
| \<@               | Yes           |                                |
| &&               | Yes           |                                |
| \|\|               | Yes           | The rows of an array of arrays may differ in length; a row added to a `NULL` or empty array of arrays gives an array of that row |
| array_append       | Yes           |                                |
| array_cat          | Yes           |                                |
| array_dims         | Yes           | Each dimension is the length of the first element at its level; `NULL` when one of those is `NULL` or empty |
| array_fill         | Yes           | Lower bounds must be 1; dimensions taken from a column fill one-dimensional arrays unless written as `ARRAY[...]`; up to 6 dimensions |
| array_lower        | Yes           |                                |
| array_ndims        | Yes           | `NULL` when the first element at some level is `NULL` or empty |
| array_position     | Yes           |                                |
| array_positions    | Yes           |                                |
| array_prepend      | Yes           |                                |
| array_remove       | Yes           |                                |
| array_replace      | Yes           |                                |
| array_sample       | Yes           | Arrays of up to 4294967296 elements |
| array_shuffle      | Yes           | Arrays of up to 4294967296 elements |
| array_to_string    | Yes           |                                |
| array_upper        | Yes           |                                |
| array_cardinality  | Yes           | via cardinality()              |
| trim_array         | Yes           |                                |
| unnest             | Partial       | A nested array opens one level, and `recursive := true` opens all. An array of a composite type gives one column in `FROM` |

#### Range
| Feature                  | Support State | Details |
|--------------------------|---------------|---------|
| @>                       | Yes           | A string literal on the right is read as an element, not a range or multirange: write `r @> '[2,3)'::int4range` to test a range |
| \<@                      | Yes           | A string literal on the left is read as an element, not a range or multirange: write `'[2,3)'::int4range <@ r` to test a range |
| &&                       | Yes           |         |
| \<\<                     | Yes           |         |
| >>                       | Yes           |         |
| &\<                      | Yes           |         |
| &>                       | Yes           |         |
| -\|-                     | Yes           |         |
| +                        | Yes           |         |
| *                        | Yes           |         |
| -                        | Yes           |         |
| lower                    | Yes           |         |
| upper                    | Yes           |         |
| isempty                  | Yes           |         |
| lower_inc                | Yes           |         |
| upper_inc                | Yes           |         |
| lower_inf                | Yes           |         |
| upper_inf                | Yes           |         |
| range_merge              | Yes           |         |
| multirange               | Yes           |         |
| unnest                   | Yes           |         |
| CREATE TYPE ... AS RANGE | No            |         |

#### Aggregate Functions

##### Generic
| Feature                   | Support State | Details                       |
|----------------------------|---------------|-------------------------------|
| any_value                  | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| array_agg                  | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| avg                        | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| bit_and                    | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| bit_or                     | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| bit_xor                    | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| bool_and                   | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| bool_or                    | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| `count(*)`                 | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| `count("any")`             | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| json(b)_agg                | Partial       | `json_agg` and `json_agg_strict`, not `jsonb_agg`: [JSON aggregate functions](../sql/functions/json.md#json-aggregate-functions) |
| json(b)_objectagg          | No            |                               |
| json(b)_object_agg         | Partial       | `json_object_agg` and its `_strict`, `_unique` and `_unique_strict` forms, not `jsonb_object_agg`: [JSON aggregate functions](../sql/functions/json.md#json-aggregate-functions) |
| json_arrayagg              | No            |                               |
| max                        | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| min                        | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| range(_intersect)_agg      | Yes           |                               |
| string_agg                 | Yes           |                                  |
| sum                        | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| xmlagg                      | Yes           |                               |

##### Statistical
| Feature        | Support State | Details                          |
|----------------|---------------|----------------------------------|
| corr           | Yes           |                                  |
| covar_pop      | Yes           |                                  |
| covar_samp     | Yes           |                                  |
| regr_avgx      | Yes           |                                  |
| regr_avgy      | Yes           |                                  |
| regr_count     | Yes           |                                  |
| regr_intercept | Yes           |                                  |
| regr_r2        | Yes           |                                  |
| regr_slope     | Yes           |                                  |
| regr_sxx       | Yes           |                                  |
| regr_sxy       | Yes           |                                  |
| regr_syy       | Yes           |                                  |
| stddev         | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| stddev_pop     | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| stddev_samp    | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| variance       | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| var_pop        | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |
| var_samp       | Yes           | [Aggregate functions](../sql/functions/aggregates.md) |

##### Ordered-Set
| Feature            | Support State | Details                          |
|--------------------|---------------|----------------------------------|
| mode               | Yes           |                                  |
| percentile_cont    | Yes           | The fraction must be a constant |
| percentile_disc    | Yes           | The fraction must be a constant |

##### Hypothetical-Set
| Feature            | Support State | Details                          |
|--------------------|---------------|----------------------------------|
| rank               | Yes           | [Aggregate functions](../sql/functions/aggregates.md#hypothetical-set-aggregate-functions) |
| dense_rank         | Yes           |                                  |
| percent_rank       | Yes           |                                  |
| cume_dist          | Yes           |                                  |

#### Window
| Feature        | Support State | Details |
|----------------|---------------|---------|
| row_number     | Yes           |         |
| rank           | Yes           |         |
| dense_rank     | Yes           |         |
| percent_rank   | Yes           |         |
| cume_dist      | Yes           |         |
| ntile          | Yes           |         |
| lag            | Yes           |         |
| lead           | Yes           |         |
| first_value    | Yes           |         |
| last_value     | Yes           |         |
| nth_value      | Yes           |         |

#### Subquery
| Feature    | Support State | Details |
|------------|---------------|---------|
| EXISTS     | Yes           |         |
| IN         | Yes           |         |
| NOT IN     | Yes           |         |
| ANY/SOME   | Yes           |         |
| ALL        | Yes           |         |

#### Array Comparison
| Feature     | Support State | Details |
|-------------|---------------|---------|
| EXISTS      | Yes           |         |
| IN          | Yes           |         |
| NOT IN      | Yes           |         |
| ANY/SOME    | Yes           |         |
| ALL         | Yes           |         |

#### Set Returning
| Feature             | Support State | Details                                                      |
|---------------------|---------------|--------------------------------------------------------------|
| generate_series     | Yes           |  |
| generate_subscript  | Yes           |  |

#### System Information
| Feature                            | Support State | Details |
|------------------------------------|---------------|---------|
| pg_get_constraintdef               | Yes           | `CHECK` expressions are printed in SereneDB's form (for example `!=` and no casts) |
| pg_get_indexdef                    | Yes           | The access method is `inverted`. An inverted index shows its column dictionaries and options, `INCLUDE` columns and settings; ordering (`DESC`, `NULLS FIRST`) is not stored, so it is not shown |
| pg_get_viewdef                     | Yes           | The view's query in SereneDB's one-line form, each name without its schema where the `search_path` leads to it |
| pg_get_ruledef                     | Yes           | The `_RETURN` rule of a view, around the same query text |
| pg_get_triggerdef                  | Yes           | A trigger runs a statement, which takes the place of `EXECUTE FUNCTION` |
| pg_get_functiondef                 | Yes           | A body given as a string is printed as written, a `RETURN` or `BEGIN ATOMIC` body in SereneDB's form. A macro is printed as `CREATE MACRO` with its text as written |
| pg_get_function_arguments          | Yes           |  |
| pg_get_function_identity_arguments | Yes           |  |
| pg_get_function_result             | Yes           |  |
| pg_get_function_arg_default        | Yes           |  |
| pg_get_function_sqlbody            | Yes           | The body of a function made with `RETURN` or `BEGIN ATOMIC`; `NULL` for a macro and a body given as a string, which `prosrc` shows |
| pg_get_partkeydef                  | Yes           | Always `NULL`, as is `pg_get_partition_constraintdef`: there are no partitioned tables |
| pg_get_statisticsobjdef            | Yes           | Always `NULL`, as are `pg_get_statisticsobjdef_columns` and `pg_get_statisticsobjdef_expressions`: there are no extended statistics |
| pg_get_serial_sequence             | Yes           | The sequence that belongs to the column: one made with `SERIAL` or `GENERATED ... AS IDENTITY`, or with `OWNED BY` |
| pg_get_replica_identity_index      | Yes           | The index of the table's primary key; `NULL` for a table without one |
| format_type                        | Yes           | Prints type modifiers, for example `numeric(10,2)`, `character varying(50)` and `timestamp(3) without time zone` |
| to_regclass                        | Yes           | Also `to_regtype`, `to_regtypemod`, `to_regproc`, `to_regprocedure`, `to_regnamespace`, `to_regrole`, `to_regcollation`, `to_regoper` and `to_regoperator`; they return `NULL` where the cast would fail |
| pg_input_is_valid                  | Yes           | Also `pg_input_error_info`. For `bytea`, `cidr`, `pg_lsn` and the `reg*` types it reports PostgreSQL's message, detail, hint and SQLSTATE; for other types the message of the failed cast, with SQLSTATE `22P02` |
| pg_get_userbyid                    | Yes           |  |
| getpgusername                      | Yes           |  |
| pg_basetype                        | Yes           |  |
| pg_collation_for                   | Yes           | An untyped string literal is `text`, so it has the default collation |
| system_user                        | Yes           | Also the `SYSTEM_USER` keyword. The [authentication method](../../operate/security/client-authentication.md) and the role, for example `scram-sha-256:alice`; `NULL` for a login a `trust` rule admits |
| pg_get_keywords                    | Yes           | Lists the keywords of SereneDB's parser, among them `pivot` and `qualify`, which PostgreSQL does not reserve. A word the parser takes both as a column name and as a type or function name, such as `struct`, is listed once, as unreserved. `barelabel` and `baredesc` are `NULL`: the parser does not say which keywords can be a bare column label |
| pg_table_is_visible                | Yes           | Also `pg_type_is_visible`, `pg_function_is_visible`, `pg_collation_is_visible` and `pg_ts_dict_is_visible` |
| obj_description                    | Yes           | Also `col_description` |
| shobj_description                  | Yes           | Comments on databases, roles and tablespaces |
| pg_describe_object                 | Partial       | Also `pg_identify_object`. Tables, views, indexes, sequences, composite types and their columns, functions, types, schemas, roles and their memberships, default privileges, constraints, column defaults, view rules, triggers, text search dictionaries, databases, servers, foreign-data wrappers, subscriptions, collations, languages, access methods and tablespaces; other object classes return `NULL` |
| pg_get_acl                         | Yes           |  |
| pg_relation_is_updatable           | Yes           | Also `pg_column_is_updatable`. Tables are updatable, views are not |
| pg_sequence_last_value             | Yes           |  |
| pg_sequence_parameters             | Yes           | Also `pg_get_sequence_data` |
| pg_options_to_table                | Yes           |  |
| pg_encoding_to_char                | Yes           | Also `pg_char_to_encoding` |
| pg_tablespace_location             | Yes           | The location in normal form; an empty string for `pg_default` and `pg_global`, and `NULL` for an OID that is not a tablespace |
| pg_tablespace_size                 | Yes           | `pg_default` counts the files of the tables and indexes in the server directory and `pg_global` the catalog that all databases share |
| pg_tablespace_databases            | Yes           | Lists the databases with files in the tablespace |
| pg_size_bytes                      | Yes           |  |
| pg_column_size                     | Partial       | Counts a value as it is held in memory: a value read from a table counts as a computed one, so a short string takes 4 bytes more than its length. A whole row, as in `pg_column_size(t)`, counts as in PostgreSQL |
| pg_column_compression              | Yes           | Always `NULL`, as is `pg_column_toast_chunk_id`: values are not compressed or stored out of line one by one |
| pg_my_temp_schema                  | Yes           | Also `pg_is_other_temp_schema`. `0` until the session makes a temporary object |
| pg_current_xact_id                 | Partial       | The number that [`txid_current()`](../sql/functions/utility.md#txid_current) returns too. `pg_xact_status` is not supported |
| acldefault                         | Yes           | Also `aclexplode` |
| makeaclitem                        | Yes           |  |
| has_table_privilege                | Yes           | Also `has_column_privilege`, `has_any_column_privilege`, `has_sequence_privilege`, `has_schema_privilege`, `has_database_privilege`, `has_function_privilege`, `has_type_privilege` and `pg_has_role`, with the role and the object given by name or by oid |
| has_server_privilege               | Yes           | Also `has_foreign_data_wrapper_privilege` (`clickhouse_fdw`, `iceberg_fdw`, `postgres_fdw` and `serenedb_fdw`) and `has_tablespace_privilege` |
| has_parameter_privilege            | Yes           | `true` for superusers and `false` for other roles: privileges on settings cannot be granted |
| has_largeobject_privilege          | Yes           | Always `NULL`: there are no large objects |
| pg_settings_get_flags              | Partial       | An empty array for every setting, `NULL` for an unknown name |
| unicode_version                    | Yes           | Also `icu_unicode_version` and `unicode_assigned`; both versions are `17.0` |
| pg_current_logfile                 | Yes           | Always `NULL`: there is no logging collector |
| pg_jit_available                   | Yes           | Always `false`, as is `pg_numa_available` |
| pg_collation_actual_version        | Yes           | Also `pg_database_collation_actual_version`; always `NULL`: collations are not versioned |
| pg_safe_snapshot_blocking_pids     | Yes           | Also `pg_blocking_pids`; always an empty array |
| pg_available_wal_summaries         | Yes           | Returns no rows |
| pg_partition_tree                  | Yes           | Also `pg_partition_ancestors`; both return no rows, and `pg_partition_root` returns `NULL`: there are no partitioned tables |
| pg_extension_update_paths          | Yes           | Fails for every extension name: no extension is available |
| pg_wal_lsn_diff                    | Yes           | Also `pg_lsn(numeric)` |
| pg_restore_relation_stats          | Partial       | Also `pg_restore_attribute_stats`; accept the arguments `pg_dump --statistics` writes and return `false`: imported statistics are not kept |
| pg_clear_relation_stats            | Yes           | Also `pg_clear_attribute_stats`; there are no imported statistics to clear |
| pg_stat_get_*                      | Partial       | `pg_stat_get_live_tuples` returns the table's row count and `pg_stat_get_db_numbackends` the database's sessions. `pg_stat_get_db_xact_commit`, `pg_stat_get_db_xact_rollback`, `pg_stat_get_db_sessions` and `pg_stat_get_db_session_time` count from server start. Other counters and durations, function statistics included, are `0`, and timestamps `NULL` |

## Behavioral Differences from PostgreSQL

Even where a feature is supported, SereneDB intentionally diverges from PostgreSQL in a few places. SereneDB's SQL dialect closely follows PostgreSQL conventions; the exceptions are listed below.

### Floating-Point Arithmetic

A division by zero raises a `Division by zero` error with SQLSTATE `22012`, as in PostgreSQL, `'NaN'::float8 / 0` is `NaN`, and operations involving infinity values follow the [IEEE Standard for Floating-Point Arithmetic (IEEE 754)](https://en.wikipedia.org/wiki/IEEE_754) on both engines. `exp` and `power` raise `value out of range: overflow` or `underflow` when a finite argument gives a result beyond the double range, such as `exp(1000)`, or one that rounds to zero, as PostgreSQL does. One case differs: `+`, `-`, `*` and `/` on floats return `Infinity` when the result overflows, where PostgreSQL raises the overflow error. [`SET ieee_floating_point_ops = true`](../settings.md#ieee-floating-point-operation-semantics) makes a division by zero return `Infinity`, `NaN` or `-Infinity` instead. In SereneDB:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_001" />

On an attached PostgreSQL:

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_006" />

Mathematical functions raise PostgreSQL's errors for an argument outside their domain, such as `ln(0)` or `sqrt(-1)`:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_017" />

With `ieee_floating_point_ops` on, an argument outside the domain gives `NaN` or `±Infinity` instead, and `exp(1000)` gives `Infinity`.

<a id="integer-division-operator-"></a>

### The `//` Operator

Integer division itself behaves exactly like PostgreSQL: when both operands are integers, `/` performs integer division, so both engines return `0` here:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_002" />

The divergence is that SereneDB additionally accepts the `//` operator as an explicit integer-division spelling, which PostgreSQL does not provide (on PostgreSQL `//` raises `operator does not exist`):

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_003" />

This returns `0`.

### `UNION` of Boolean and Integer Values

The following query fails in PostgreSQL but successfully completes in SereneDB:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_004" />

On an attached PostgreSQL, the same query raises an error:

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_003" />

SereneDB instead performs an enforced cast and completes the query, returning the rows shown above.

### Implicit Casting on Equality Checks

SereneDB performs implicit casting on equality checks, e.g., converting strings to numeric and boolean values.
Therefore, there are several instances where PostgreSQL throws an error while SereneDB successfully computes the result. Each expression below is evaluated on both engines -- the PostgreSQL column runs it on an attached PostgreSQL via `postgres_query`, the SereneDB column evaluates it locally:

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_001" />

### Names in Another Case {#case-sensitivity-for-quoted-identifiers}

Unquoted names fold to lowercase and quoted names keep their case, as in PostgreSQL. A query looks for the exact name first, in the same order as PostgreSQL. Where PostgreSQL then has an error, because nothing has this name, SereneDB looks again and ignores case:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/names_other_case" />

**Why:** files and other databases bring names such as `UserId`, and a query should find them without knowing how they are written. A query that works in PostgreSQL keeps its result, since the second look comes only where PostgreSQL fails.

Statements that create, change or drop objects match only the exact name, as in PostgreSQL, so `DROP TABLE IF EXISTS users` never drops `"Users"`. [Names in queries](../sql/identifiers-and-keywords.md#columns-in-queries) has all the rules. `serenedb shell` follows them too.

### Names with Two Meanings {#names-with-two-meanings}

One kind of query works in PostgreSQL and is an error in SereneDB: the exact name belongs to an outer query or is a parameter, and a column of the query itself differs from it only in case. Here PostgreSQL takes the `id` of `orders`, so the condition is true for every order:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/names_two_meanings" />

**Why:** either `id` could be meant. A wrong guess changes the result without a message, here it would delete all orders. The name of the table or the exact name of the column makes the query clear, and then it means the same in PostgreSQL.

### The Word `user`

`user` is the column of that name where the query has one, and the current role otherwise. PostgreSQL always takes the role, and a column `user` needs quotes there:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/word_user" />

**Why:** `user` is a usual column in files and logs, and the role in its place would be a wrong result without an error. `current_user`, `session_user`, `current_date` and the other words of this kind are always functions, as in PostgreSQL.

### Aliases of the `SELECT` List

`WHERE`, `GROUP BY`, `HAVING` and the later items of the `SELECT` list can use an alias of the `SELECT` list, where PostgreSQL has an error or knows it only in `GROUP BY` and `ORDER BY`. A column of the same name goes first, so a query that works in PostgreSQL keeps its result:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/select_aliases" />

**Why:** an expression doesn't have to be written twice.

### Repeated Column Names

`CREATE TABLE ... AS` and `CREATE VIEW` number the names that a query repeats. PostgreSQL has the error `column "id" specified more than once`:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/repeated_names" />

**Why:** the result of a join can be saved without listing its columns.

### Long Names

A name keeps all its characters. PostgreSQL cuts it after 63 bytes. **Why:** the columns of files can have longer names, and two of them that begin alike stay two columns.

A name can't start with U+FFFE or U+FFFF. **Why:** Unicode reserves these two characters for the internal use of programs, and SereneDB marks hidden columns of a query with them.

### Other Databases and Foreign Servers

- **A query can use tables of other databases:** `SELECT * FROM shop.public.orders`. PostgreSQL has the error `cross-database references are not implemented`. **Why:** one query can join them, and no data has to be copied between databases. [`USE`](../sql/statements/use.md) changes the current database of a session, where PostgreSQL needs a new connection. Both need the `CONNECT` privilege on the database.
- **An `oid` stands for one object of the whole instance:** `oid::regclass` of a table in another database gives its full name, `shop.public.orders`, and `pg_get_viewdef` and the other functions by `oid` answer for it. PostgreSQL knows the numbers of the current database only and gives back the number or `NULL`. **Why:** `'shop.public.orders'::regclass` has an `oid`, and the `oid` has to lead back to the same table.
- **A foreign server belongs to the instance, and its tables have names:** `SELECT * FROM crm.public.users` after `CREATE SERVER crm`. In PostgreSQL, a server belongs to one database, and each of its tables needs a foreign table first. **Why:** `crm.public.users` means the same in every database, and there are no copies of table definitions that become outdated. In return, databases and servers share one set of names. [Differences of `CREATE SERVER`](../sql/statements/create-server.md#differences-from-postgresql) has the details.
- **`ATTACH` makes a server for one session**, which PostgreSQL doesn't have. **Why:** a look into another database needs no permanent object and no privileges for others.

### Temporary Functions

A temporary function or macro can be called by its name alone. PostgreSQL needs `pg_temp.` before it:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/temporary_function" />

**Why:** temporary tables work by their name alone too. A permanent function that fits the call goes first, so a temporary one can't take the place of a function that the code of other roles calls.

### Calls That Fit Several Functions

When PostgreSQL's rules leave several overloads of a function for a call, PostgreSQL has the error `function ... is not unique`. SereneDB calls the one whose types are [closest to the arguments](../sql/statements/create-macro.md#overloading), and a text without a type is closer to a number than to a date or a boolean:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/closest_overload" />

**Why:** fewer calls need a cast. A call that works in PostgreSQL goes to the same function here.

### New Types for Columns of Views

`ALTER TABLE ... ALTER COLUMN ... TYPE` works on a column that a view uses, and the view shows the new type. PostgreSQL refuses it with `cannot alter type of a column used by a view or rule`. When the view's query doesn't work with the new type, the statement fails here too. The same holds for functions with a `RETURN` or `BEGIN ATOMIC` body, and for triggers. **Why:** a view doesn't have to be dropped and created again with all its grants for each change of a type.

### Row Types in Columns

When a column of one table has the row type of another table, as in `CREATE TABLE archive (row_of orders)`, no column of `orders` can be added, dropped or renamed. PostgreSQL refuses only a change of a column's type there, and a new column with a default. **Why:** the rows of `archive` are stored with the fields of `orders`, and each of them would have to be written again.

### Conflicts Are Errors, Not Waits

When two transactions change the same row or the same object, the second one fails with SQLSTATE `40001`, and the client runs it again. PostgreSQL makes it wait for the end of the first one. **Why:** a transaction never waits for the lock of another one. A long query can't hold up an `ALTER TABLE` and everything behind it, and deadlocks don't exist. [Isolation level](../sql/statements/transactions.md#isolation-level) lists what conflicts.

### `CREATE DATABASE` in Transactions

`CREATE DATABASE` can run in a transaction and be rolled back like any other DDL. PostgreSQL refuses it inside of a transaction block. **Why:** a script that sets up a database with its tables either succeeds or leaves nothing behind.

<a id="using-double-equality-sign-for-comparison"></a>

### `==` as an Equality Operator

SereneDB supports both `=` and `==` for equality comparison, while PostgreSQL only supports `=`.

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_009" />

SereneDB returns `true`, while on an attached PostgreSQL the same query errors (`==` is not a PostgreSQL operator):

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_004" />

Note that the use of `==` is not encouraged due to its limited portability.

<a id="vacuuming-tables"></a>

### `VACUUM` and `ANALYZE`

In PostgreSQL, the `VACUUM` statement garbage collects tables and analyzes tables. In SereneDB, `VACUUM` and [`ANALYZE`](../sql/statements/analyze.md) without options do no work on SereneDB tables: their statistics follow their rows, and background compaction drops deleted rows as it merges segments. To reclaim space at once, use [`VACUUM (COMPACT_TABLE)`](../sql/statements/vacuum.md), which rewrites a table's segments without its deleted rows.

### Strings

SereneDB escapes characters such as `'` when it serializes strings inside nested data structures -- for example, casting a list that contains a quote to text:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_010" />

PostgreSQL's array-to-text conversion leaves the quote unescaped instead:

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_002" />

An array or a row cast to text, and the functions that turn their arguments into text (`concat`, `concat_ws`, `format` and `array_to_string`), use SereneDB's text form: brackets and spaces for arrays, `true` and `false` for booleans, and the netmask for `inet` values. PostgreSQL writes `{1,2}`, `(t,1)`, `t` and `10.0.0.1` there. Rows sent to a client are not affected: a client receives PostgreSQL's text form for every type.

<SqlLogicTest id="sql/dialect/postgresql_compatibility/text_forms" />

### Integers Mixed with `real`

An integer combined with a `real` value is computed in `real`, where PostgreSQL computes it in `double precision`, so an integer beyond 2^24 loses precision in such a comparison or sum. Cast one operand to `double precision` to compare or add as PostgreSQL does:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/integer_and_real" />

### Functions

#### `regexp_extract` Function

Unlike PostgreSQL's `regexp_substr` function, SereneDB's `regexp_extract` returns empty strings instead of `NULL`s when there is no match:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_014" />

#### `date_part` Function

Most parts extracted by the [`date_part` function](../sql/functions/date-and-time.md#date_part) are returned as integers. Since there are no infinite integer values in SereneDB, `NULL`s are returned for infinite timestamps:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_016" />

### Resolution of Type Names in the Schema

SereneDB looks for the type of a column along the `search_path`, as PostgreSQL does, and then in the schema of the table, in [`CREATE TABLE`](../sql/statements/create-table.md) and in `ALTER TABLE`. For example:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_011" />

On an attached PostgreSQL, the same `CREATE TABLE` errors because PostgreSQL does not resolve the unqualified type name in the table's schema:

<SqlLogicTest id="compatibility/postgresql_comparisons_pgscan/example_005" />

SereneDB runs the statement and creates the table successfully, confirmed by the following query:

<SqlLogicTest id="sql/dialect/postgresql_compatibility/example_012" />
