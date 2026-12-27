---
title: Multidimensional Search
sidebar_position: 10
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

`sdb_curve(ROW(...))` maps a point of two to eight values to a position on a space-filling curve. An [inverted index](./index.md) on that expression can narrow a range query over several columns at once.

## The curve function

You can select, compare or store the result of `sdb_curve(ROW(c1, ..., cN))`. Using it in `ORDER BY` sorts the rows along the curve. The first argument is a `ROW(...)` or STRUCT of two to eight coordinates, which can have different types. The function returns a BLOB of up to 32 bytes, or NULL if the point or any coordinate is NULL. Supply the options by name in any order, with constant values. Unknown or repeated names raise an error.

| Option | Default | Meaning |
| --- | --- | --- |
| `kind` | `'morton'` | `'morton'` or `'hilbert'`, see [Choosing a curve](#choosing-a-curve). |
| `max_level` | the most bits a coordinate needs, up to `256 / dimensions` | 1 through 64 bits of each coordinate in the code, 256 bits in all, see [Choosing a depth](#choosing-a-depth). |
| `lower`, `upper` | NULL | `ROW(...)`s or STRUCTs with one value per coordinate that normalize the axes, see [Axis normalization](#axis-normalization). |

Coordinates can be signed integers through BIGINT, unsigned integers through UBIGINT, FLOAT, DOUBLE, DATE, TIMESTAMP, TIMESTAMPTZ and INET, and can be expressions over several columns. The function encodes integers directly, preserving precision beyond the 53 bits of a DOUBLE before the depth limit applies. Decimals, 128-bit integers and other timestamp resolutions need an explicit cast. As in SQL, NaN equals NaN and sorts above positive infinity. Negative zero and positive zero compare equal.

## Indexing and searching

Index the call as an expression. Query the index by name and match the same call with `@@ ts_between(lower, upper, lower_inclusive, upper_inclusive)`.

<SqlLogicTest id="search/curve-search/points" />

Repeat the indexed call with the same coordinates and options on the left side of `@@`. Write the point as `ROW(...)` or a struct literal so the query can check each coordinate. A call on a STRUCT column can be indexed but does not support box searches.

Each bound is a `ROW(...)` with one value per coordinate. A NULL component leaves that side of one coordinate open. A NULL bound leaves that side open for every coordinate. An inverted interval matches nothing. The inclusivity flags apply to every coordinate. For mixed endpoints, write ordinary ranges. A row with any NULL coordinate never matches `@@`, even when that coordinate has no bounds.

The bounds must be constants or parameters of a prepared statement. Use this condition on its own or as a top-level `AND` term in `WHERE`. Nesting it inside `OR` or `NOT` or adding modifiers such as `::boost` raises an error.

The search covers the box with up to `sdb_curve_max_intervals` curve intervals, 64 by default. If a box needs more intervals, the search reads a wider part of the index. It checks the original coordinates of the selected rows, so the limit and the precision of the code affect query cost without changing which rows match.

Use integer bounds for integer coordinates. FLOAT and DOUBLE also accept decimal and floating point bounds. Dates, timestamps, timestamps with time zone and INET need bounds of their own type. Cast other bounds explicitly.

Ordinary ranges also use the curve when every coordinate of an indexed call has both a lower and an upper constant bound. Supported predicates are `BETWEEN`, `>=`, `<=`, `>`, `<` and `=`. Equality supplies both endpoints, and several ranges on one coordinate are intersected. Coordinates match the components of the indexed point, also through order-preserving widening casts within the signed or unsigned integer family and from FLOAT to DOUBLE.

## Cartesian geometry

Use `GEOMETRY('SDB:CARTESIAN')` for shapes on a flat surface, such as rooms on a floor plan. Coordinates are in the units of your data and edges are straight. Index `sdb_cartesian(shape)` and include the original geometry so that the query can check each candidate against the exact shape.

<SqlLogicTest id="search/curve-search/cartesian" />

Query the index with a spatial predicate on the original shape and a constant geometry, in either order. The index can narrow the search for `ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Covers`, `ST_CoveredBy`, `ST_Touches`, `ST_Crosses` and `ST_Overlaps`. A match on the curve alone can include a point inside a polygon's hole. The spatial predicate decides which rows to return.

Only the X and Y coordinates determine a match. The spatial predicates use floating-point tolerances, so two very close points or a point near a short segment can count as touching. With very short edges, the index can select more candidates for the spatial predicate to check.

`sdb_cartesian` returns a list of binary keys, an empty list for an empty shape and NULL for NULL. Supply its options by name as constants.

| Option | Default | Meaning |
| --- | --- | --- |
| `kind` | `'morton'` | Choose `'morton'` or `'hilbert'`. |
| `max_level` | 64 | Maximum depth from 0 to 64. At 0 every nonempty shape shares a single cell. |
| `shape_cells` | 16 | Maximum cells per indexed shape, from 1 to 4096. A higher limit can increase index size. |
| `max_cells` | 64 | Maximum cells per query shape, from 1 to 4096. A higher limit can narrow the search at the cost of more lookups. |

For longitude and latitude, use a [geospatial index](./geospatial-search.md).

## Axis normalization

By default each axis spans the whole range of its type. At a reduced depth, a code keeps only the leading bits. Nearby values can then share a code, especially when they occupy a small part of the range. Set `lower` and `upper` to the expected range of each axis to make better use of those bits.

<SqlLogicTest id="search/curve-search/normalized" />

Integers, dates and timestamps inside the declared range keep distinct codes along their axis when the depth holds all bits of that range. FLOAT and DOUBLE values are mapped linearly onto the range, and an INET value takes the position of its network. IPv6 ranges are described in [INET coordinates](#inet-coordinates). Values outside the range take the position of the nearest end and are still found, since the exact check compares the real values. A NULL component leaves that axis as it is. Every pair of bounds needs `lower < upper`. FLOAT and DOUBLE bounds and their difference must be finite, while date and timestamp bounds can be infinite. The bounds are part of the call, so the query repeats them.

## INET coordinates

INET values order by family, then network, then mask, then address, where the network is the address with the bits past the mask cleared. IPv4 networks occupy the lower half of the axis. IPv6 networks occupy the upper half, ordered by their leading 63 bits. The exact check also compares the mask, the host bits and the remaining IPv6 bits. Normalization bounds must have increasing positions, so bounds in one network, such as `10.0.0.0/24` and `10.0.0.255/24`, cannot define a range.

When `lower` and `upper` of an INET coordinate are both IPv6 addresses, the axis measures the full 128-bit distance of a network from `lower`. A range of up to 2^64 addresses, such as one /64 subnet, keeps every host distinct. A wider range keeps the leading 64 bits of the distance. Networks outside the range, IPv4 networks included, take the position of the nearest end. Hosts of one subnet need such a range, as their leading 63 bits are the same.

## Choosing a depth

`max_level` sets the number of bits of each coordinate in the code. The default starts with the widest axis and reduces the depth as needed to fit the combined code into 256 bits. The axis widths are 8 bits for TINYINT, 16 for SMALLINT and 32 for INTEGER and DATE, including the unsigned forms of the integer types. BIGINT, UBIGINT, timestamps, FLOAT, DOUBLE and INET use 64 bits. A normalized integer, date, timestamp or IPv4 axis uses the bits of its declared range, for example 7 for `[0, 100]` and 37 for one day of timestamps. A normalized IPv6 range needs the bits of its size, up to 64, and a normalized FLOAT or DOUBLE axis uses 64. The limit caps the depth at 51 for five dimensions, 42 for six, 36 for seven and 32 for eight. The exact SQL result is preserved even if different points share a code. `max_level := NULL` asks for the default, and an explicit value equal to the default names the same call.

A smaller depth can make the index smaller and increase the number of rows the query checks. Codes wider than 128 bits may cost more to search, especially for boxes that span many distinct points.

BIGINT identifiers or counts far below `2^32` share their upper 32 bits. With `max_level := 32`, such values are indistinguishable along that axis unless you normalize it.

## Choosing a curve

Morton interleaves coordinate bits. Hilbert takes more work to encode and can group a box into fewer intervals. Both return the same rows after the coordinate check.

Try a curve when queries constrain several independent coordinates to narrow ranges. If queries usually constrain one axis, cover a large part of the data or search strongly correlated coordinates, compare against per-column indexes. Use `EXPLAIN ANALYZE` to compare posting lists, postings and query time on representative boxes.
