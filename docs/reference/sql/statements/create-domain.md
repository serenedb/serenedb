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

A column or a value of a domain over a built-in type is described by the base type: to clients, in `pg_attribute` and `information_schema.columns`, and by `pg_typeof`. A domain over an enum or a composite type is described by the domain itself. The domain appears in `pg_type` with `typtype` `d` and its constraints in `pg_constraint`; the `information_schema` views `domains` and `domain_constraints` list domains and their constraints.

## Limitations

- `ALTER DOMAIN ... ADD CONSTRAINT` without `NOT VALID`, `ALTER DOMAIN ... ADD CONSTRAINT ... NOT NULL`, `ALTER DOMAIN ... SET NOT NULL` and `ALTER DOMAIN ... VALIDATE CONSTRAINT` are not supported.
- `ALTER DOMAIN ... RENAME TO` and `ALTER DOMAIN ... SET SCHEMA` fail while a column uses the domain.
- A domain cannot be defined over a domain of another database.
- A type alias (`CREATE TYPE name AS type`) cannot be defined over a domain.
- `information_schema.column_domain_usage` does not list a column of a domain over a built-in type.
- A query parameter cast to a domain (`$1::name`) is not checked until a table stores it.
