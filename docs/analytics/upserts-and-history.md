---
redirect_from:
- /docs/cookbook/sql_features/merge
- /docs/guides/sql_features/merge
- /docs/preview/guides/sql_features/merge
- /docs/stable/guides/sql_features/merge
title: "SCD Type 2 in SQL: keep row history with MERGE"
sidebar_label: SCD Type 2 with MERGE
description: "What SCD Type 2 is and how to keep a Slowly Changing Dimension Type 2 table in SQL: close old versions with MERGE, add new ones and query any day."
split: page
sidebar_position: 3
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

A [Slowly Changing Dimension Type 2](https://en.wikipedia.org/wiki/Slowly_changing_dimension) (SCD Type 2) table keeps every version of a row by adding a row for each change, with the dates the version was valid (`valid_from` and `valid_to`) and a current flag (`is_current`), and this page builds one in SQL with `MERGE INTO`.

Such a table answers questions such as "where did Alice work on 15 March?", which makes it useful for audit trails, data warehouses and reports over time. The common SCD types differ in what they keep when a value changes:

| Type | When a value changes | History kept |
| --- | --- | --- |
| SCD Type 1 | The row is overwritten with the changed value. | None: only the latest value. |
| SCD Type 2 | The current row is closed with an end date, and a row with the changed value is added. | Every version, with the dates it was valid. |
| SCD Type 3 | The old value moves to a column such as `previous_office`, and the changed value takes its place. | One earlier value per column. |

<a id="why-use-merge-in-serenedb"></a>

This recipe builds a Type 2 table from a daily list of employees. [`MERGE INTO`](../reference/sql/statements/merge-into.md) finds what changed since the last run and closes the old versions, so nothing is ever deleted. It is simpler and faster than the same logic written in Python with pandas. For a Type 1 table, see [Merge without a history](#merge-without-a-history).

<a id="prerequisites"></a>
<a id="build-an-scd-type-2-dimension-table"></a>
<a id="step-2-create-the-master-target-table"></a>

## Create the history table

Each row of `employee_history` is one version of an employee. `valid_from` is the first day of the version and `valid_to` the first day after it. The current version has no `valid_to`, which makes queries for the current rows faster:

<SqlLogicTest id="analytics/upserts-and-history/history" />

`is_current` is a [generated column](../reference/sql/statements/create-table.md#generated-columns), so it always agrees with `valid_to`. The primary key allows one version per employee and day. If other tables refer to a single version, also give the table a surrogate key, such as a column with `DEFAULT nextval('employee_version_seq')`.

<a id="step-1-create-the-incoming-source-table"></a>

## Load the new data

`employees_today` holds the list as it is on 1 April:

<SqlLogicTest id="analytics/upserts-and-history/today" />

Alice and Erin have another office than in the history, Carol is missing and Dave is new.

<a id="step-3-perform-the-merge-statement"></a>

## Close the old versions

`MERGE INTO` compares the history with today's list and sets `valid_to` for every employee who changed or left. Open a transaction first: other sessions then see the closed versions and the new ones at the same moment.

<SqlLogicTest id="analytics/upserts-and-history/close_versions" />

<a id="key-terminology"></a>

| Part of the statement | What it does |
| --- | --- |
| `MERGE INTO employee_history` | Names the target, the table that changes. |
| `USING employees_today` | Names the source. It can be a table, a query in parentheses or a file, such as `USING 'employees.csv' AS today`. |
| `ON` | Pairs each employee of the list with the employee's current version. |
| `WHEN MATCHED AND ...` | Applies to employees in both tables with a different name, department or office. |
| `WHEN NOT MATCHED BY SOURCE AND ...` | Applies to employees who are missing from the list. |
| `RETURNING merge_action, ...` | Returns the changed rows. `merge_action` is `INSERT`, `UPDATE` or `DELETE`. |

`IS DISTINCT FROM` compares `NULL` like any other value. Erin had no office before, and a comparison with `<>` would miss the change.

<a id="step-4-insert-new-current-versions-for-changed-records"></a>

## Add the new versions

Every employee on the list without a current version gets one. These are the employees whose old version was just closed, and the new ones:

<SqlLogicTest id="analytics/upserts-and-history/add_versions" />

Running both statements again with the same list changes nothing. To run them every night, replace the date with `CURRENT_DATE` and put the whole transaction into a [job](../reference/sql/statements/create-job.md).

<a id="step-5-query-the-results"></a>

## Query the history

The table holds the old and the new versions side by side:

<SqlLogicTest id="analytics/upserts-and-history/whole_history" />

For the latest state, filter on `is_current`:

<SqlLogicTest id="analytics/upserts-and-history/current" />

<a id="step-6-examine-a-single-employee"></a>

All versions of one employee show what changed and for how long each version was valid:

<SqlLogicTest id="analytics/upserts-and-history/one_employee" />

To see the state on a day, select the versions that were valid on it:

<SqlLogicTest id="analytics/upserts-and-history/on_a_day" />

<a id="common-patterns-and-variations"></a>

## Merge without a history

Other combinations of the clauses cover tables that keep only the latest state:

| Goal | Clauses |
| --- | --- |
| Update the rows that exist and insert the others (upsert) | `WHEN MATCHED THEN UPDATE` and `WHEN NOT MATCHED THEN INSERT` |
| Make the table equal to the source | The same two, and `WHEN NOT MATCHED BY SOURCE THEN DELETE` |
| Only add new rows | `WHEN NOT MATCHED THEN INSERT` |

<a id="best-practices"></a>

## Check a MERGE before you keep it

- Run the statement between `BEGIN` and `ROLLBACK` with `RETURNING merge_action, *` to see which rows it would change.
- Each row of the target may match one row of the source at most. Otherwise the statement fails with `MERGE INTO command cannot affect the same target row more than once`. If the source can hold several changes of one row, keep the last one with `SELECT DISTINCT ON`.

## See also

- [`MERGE INTO`](../reference/sql/statements/merge-into.md)
- [`CREATE JOB`](../reference/sql/statements/create-job.md)
