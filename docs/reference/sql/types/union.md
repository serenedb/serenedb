---
redirect_from:
    - /docs/sql/data_types/union
title: "UNION data type: one column, several value types"
sidebar_label: Union
description: "The UNION data type holds values of different types in one column: create, read, compare and cast them. To combine query rows, see the UNION operator."
split: headings
sidebar_position: 9
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

The `UNION` data type lets one column hold values of different types, such as a percentage in one row and an amount of money in the next. This page describes the data type. To combine the rows of two queries with `SELECT ... UNION SELECT ...`, see the [`UNION` operator](../select/set-operations.md#union).

A `UNION` type has members, each with a name and a type. A value holds one of the members and keeps the name of that member, called the tag:

<SqlLogicTest id="reference/sql/types/union/discounts" />

The type of a value decides its member. `15` is an integer and becomes a `percent_off`, and `5.00` is a `DECIMAL` and becomes an `amount_off`. [`union_value`](../functions/union.md) names the member, which makes `20` an `amount_off`.

## Create a UNION column {#example}

List the members in parentheses after `UNION`, each with a name and a type. To use the type for several columns, give it a name with [`CREATE TYPE`](../statements/create-type.md):

<SqlLogicTest id="reference/sql/types/union/named_type" />

These rules apply to the members:

- A type has at least 1 and at most 255 members.
- Each name is unique. Letter case doesn't matter, so `email` and `Email` are the same name.
- A member can have any type, including a list, a struct or another `UNION`.
- Several members can have the [same type](#same-type).

Use a [`STRUCT`](./struct-and-row.md) for values that have several fields at once, and a [`VARIANT`](./variant.md) for a column whose types you don't know in advance.

## Read a member of a UNION value {#read-a-member}

Write the name of the member after a dot, or pass it to `union_extract`. The result has the type of the member, and it is `NULL` when the value holds another member:

<SqlLogicTest id="reference/sql/types/union/read_members" />

A name that isn't a member of the type is an error:

<SqlLogicTest id="reference/sql/types/union/unknown_member" />

## Find the member a UNION value holds {#tag}

`union_tag` returns the tag as an [`ENUM`](./enum.md) value. Use it to treat each member in its own way. This query applies every discount to an order of 80:

<SqlLogicTest id="reference/sql/types/union/price_by_tag" />

Tags sort in the order of the members in the type, so `percent_off` comes before `amount_off`:

<SqlLogicTest id="reference/sql/types/union/count_by_tag" />

## Casts to and from UNION {#union-casts}

A value casts to a `UNION` type on its own when one of the members can take it. A `UNION` value casts to other `UNION` types, to text and to JSON. It has no cast to the type of a member.

### Cast a value to a UNION {#casting-to-unions}

A value casts to a `UNION` type when its own type has an [implicit cast](../expressions/casting.md#implicit-casting) to the type of a member. If several members qualify, the one with the closest type takes the value. A member with the value's own type always comes first. Here the integer `7` becomes a `BIGINT`, although a `DOUBLE` could hold it too:

<SqlLogicTest id="reference/sql/types/union/pick_member" />

The cast fails when no member qualifies. For example, text has no implicit cast to a number:

<SqlLogicTest id="reference/sql/types/union/no_member" />

Name the member with `union_value` in that case. The value is then converted to the type of the member, as an explicit cast does:

<SqlLogicTest id="reference/sql/types/union/name_the_member" />

### Members of the same type {#same-type}

When two members have the same type, the value alone doesn't say which one it belongs to, and the cast fails:

<SqlLogicTest id="reference/sql/types/union/same_type" />

`union_value` names the member:

<SqlLogicTest id="reference/sql/types/union/same_type_named" />

### Cast a UNION to another UNION {#casting-between-unions}

A `UNION` value casts to another `UNION` type that has all of its members. Members are matched by name, and their order doesn't matter. The value keeps its tag and is cast to the type that the member has in the target:

<SqlLogicTest id="reference/sql/types/union/union_to_union" />

The cast fails when the target lacks one of the members, even if no value holds that member:

<SqlLogicTest id="reference/sql/types/union/union_to_union_error" />

`TRY_CAST` gives `NULL` there, also for the values of the other members:

<SqlLogicTest id="reference/sql/types/union/union_to_union_try" />

| From | To | Result |
| --- | --- | --- |
| `UNION(a INTEGER, b TEXT)` | `UNION(a INTEGER, b TEXT, c DATE)` | Works |
| `UNION(a INTEGER, b TEXT)` | `UNION(b TEXT, a INTEGER)` | Works |
| `UNION(a INTEGER, b TEXT)` | `UNION(a BIGINT, b TEXT)` | Works |
| `UNION(a INTEGER, b TEXT)` | `UNION(a SMALLINT, b TEXT)` | Fails for a number that `SMALLINT` can't hold |
| `UNION(a INTEGER, b TEXT)` | `UNION(a DATE, b TEXT)` | Fails for every number, because `INTEGER` doesn't cast to `DATE` |
| `UNION(a INTEGER, b TEXT, c DATE)` | `UNION(a INTEGER, b TEXT)` | Fails, because the target has no `c` |
| `UNION(a INTEGER, b TEXT, d DATE)` | `UNION(a INTEGER, b TEXT, c DATE)` | Fails, because the target has no `d` |

### Combine two UNION types {#combining-unions}

Where values of two `UNION` types meet, in a `UNION ALL`, a `CASE`, a `COALESCE` or a list, the result has the members of both types. Members of the same name become one, with a type that holds the values of both:

<SqlLogicTest id="reference/sql/types/union/combine_types" />

### Cast a UNION to text or JSON {#to-text-and-json}

Cast to text, a `UNION` value becomes the text of its member, without the tag. `to_json` and a cast to `JSON` give an object with the tag as its key:

<SqlLogicTest id="reference/sql/types/union/to_text_and_json" />

An object of this form casts back to the `UNION` type and keeps its tag:

<SqlLogicTest id="reference/sql/types/union/from_json" />

There is no cast from a `UNION` to the type of one of its members, because a value can hold any of them:

<SqlLogicTest id="reference/sql/types/union/to_member_type" />

[Read the member](#read-a-member) with a dot or `union_extract` to get its value.

## Compare and sort UNION values {#comparison-and-sorting}

`UNION` values are compared by tag first and then by the value of the member. Tags follow the order of the members in the type, so every `percent_off` sorts before every `amount_off`:

<SqlLogicTest id="reference/sql/types/union/order" />

All comparison operators work this way, in `WHERE`, `HAVING` and other clauses. The constant `12` is cast to the `UNION` type and becomes a `percent_off`, so this condition also finds every `amount_off`:

<SqlLogicTest id="reference/sql/types/union/compare_value" />

To compare the values of one member, read the member in the condition:

<SqlLogicTest id="reference/sql/types/union/compare_member" />

Two values with different tags are never equal. `value = 20` finds a `percent_off` of 20, and `value = 20.00` finds an `amount_off` of 20.

## NULL in a UNION column {#null}

A `UNION` column can hold `NULL`, which has no tag. A member can also hold `NULL`. Such a value has a tag, and `IS NULL` is `false` for it:

<SqlLogicTest id="reference/sql/types/union/null" />

These rules apply to a member that is `NULL`:

- A comparison with a value of the same tag is `NULL`.
- An ascending sort puts it after the other values of its tag. A `NULL` without a tag comes last.
- A cast to text gives the word `NULL`.

## Add a member to a UNION column {#add-a-member}

Change the column to a type that also has the additional member. The stored values keep their tags:

<SqlLogicTest id="reference/sql/types/union/add_member" />

A change to a type without one of the existing members fails. To remove a member, convert the values in the `USING` clause of [`ALTER COLUMN ... TYPE`](../statements/alter-table.md#set-data-type), where `union_extract` reads a member.

## UNION values in PostgreSQL clients {#clients}

PostgreSQL has no `UNION` data type. A client such as psql receives a `UNION` value as text, in the form that a cast to `TEXT` gives. Select `union_tag` too when the client needs the tag.

## UNION functions {#functions}

[Union functions](../functions/union.md) describes `union_value`, `union_extract` and `union_tag`.
