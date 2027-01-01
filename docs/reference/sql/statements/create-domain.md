---
title: CREATE DOMAIN
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `CREATE DOMAIN` statement defines a domain: a type over a base type with an optional default, collation, `NOT NULL` and `CHECK` constraints. A domain can be used wherever a type can, and every value cast to it is checked against its constraints: on `INSERT`, `UPDATE`, `MERGE` and `COPY ... FROM`, in a cast with `::` or `CAST`, for a function argument and result and for each element of an array of the domain.

## Examples

Create a domain with a `CHECK` constraint and use it as a column type. A value that violates the constraint is rejected:

<SqlLogicTest id="reference/sql/statements/create-domain/example_001" />

A domain default fills a column that has no default of its own, and `NOT NULL` rejects `NULL`:

<SqlLogicTest id="reference/sql/statements/create-domain/example_002" />

A domain over another domain checks the constraints of both:

<SqlLogicTest id="reference/sql/statements/create-domain/example_003" />

`TRY_CAST` returns `NULL` for a value that violates a domain constraint:

<SqlLogicTest id="reference/sql/statements/create-domain/example_004" />

`ALTER DOMAIN` adds, renames and drops constraints and sets the default. A constraint added with `NOT VALID` checks new values only:

<SqlLogicTest id="reference/sql/statements/create-domain/example_005" />

`DROP DOMAIN` fails while a column uses the domain; with `CASCADE` it drops those columns:

<SqlLogicTest id="reference/sql/statements/create-domain/example_006" />

## Syntax

```sql
CREATE DOMAIN name [ AS ] data_type
    [ COLLATE collation ]
    [ DEFAULT expression ]
    [ [ CONSTRAINT constraint_name ] { NOT NULL | NULL | CHECK (expression) } ] ...

ALTER DOMAIN name { SET DEFAULT expression | DROP DEFAULT }
ALTER DOMAIN name DROP NOT NULL
ALTER DOMAIN name ADD [ CONSTRAINT constraint_name ] CHECK (expression) NOT VALID
ALTER DOMAIN name DROP CONSTRAINT [ IF EXISTS ] constraint_name [ RESTRICT | CASCADE ]
ALTER DOMAIN name RENAME CONSTRAINT constraint_name TO new_constraint_name
ALTER DOMAIN name RENAME TO new_name
ALTER DOMAIN name OWNER TO new_owner
ALTER DOMAIN name SET SCHEMA new_schema

DROP DOMAIN [ IF EXISTS ] name [, ...] [ RESTRICT | CASCADE ]
```

A `CHECK` expression refers to the value being checked as `VALUE`. A constraint without a name is named `<domain>_check` or `<domain>_not_null`, with a number added when that name is taken. `COLLATE` is allowed only for a text base type.

[Export and import](./export-import-database.md) preserve the names and comments of a domain's `NOT NULL` and `CHECK` constraints, even after a rename. When you create a domain on an [attached PostgreSQL 18 database](../../../integrations/databases/postgresql.md), the constraints keep the names you give them.

The default and the `CHECK` expressions run in the domain's database, as the role whose statement casts or writes the value. That role needs `EXECUTE` on the functions they call.

`pg_typeof` and `pg_attribute` show a column or a value of a domain with the domain, clients receive it with its base type, and `information_schema.columns` lists both: the base type in `data_type` and the domain in `domain_name`. The domain appears in `pg_type` with `typtype` `d` and its constraints in `pg_constraint`; the `information_schema` views `domains` and `domain_constraints` list domains and their constraints, and `column_domain_usage` lists the columns that use them.

A function or an operator takes a value of a domain as a value of the base type. What it computes has the base type too, so `-price` can be negative although the domain of `price` forbids it, and is checked where it becomes a value of the domain, for example when it is stored. The domain stays where a value is returned as it is, as by `first_value`, and in the result of a function that is declared with it. With an overload for the domain and another one for its base type, a value of the domain calls the one for the domain.

## Limitations

- `ALTER DOMAIN ... ADD CONSTRAINT` without `NOT VALID`, `ALTER DOMAIN ... ADD CONSTRAINT ... NOT NULL`, `ALTER DOMAIN ... SET NOT NULL` and `ALTER DOMAIN ... VALIDATE CONSTRAINT` are not supported.
- A domain cannot be defined over a domain of another database.
- A type alias (`CREATE TYPE name AS type`) cannot be defined over a domain.
- A query parameter cast to a domain (`$1::name`) is not checked until a table stores it.
