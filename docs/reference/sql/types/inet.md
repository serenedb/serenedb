---
redirect_from:
    - /docs/sql/data_types/inet
title: "INET and CIDR types: IP addresses"
sidebar_label: Inet
description: "Store IPv4 and IPv6 addresses and networks in INET and CIDR columns. Test containment with <<= and >>=, index them and use functions such as host."
split: headings
sidebar_position: 14
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

| Name   | Aliases | Description                                         |
| :----- | :------ | :-------------------------------------------------- |
| `INET` |         | IPv4 or IPv6 host address with an optional netmask |
| `CIDR` |         | IPv4 or IPv6 network address                        |

An `INET` value holds an address and a netmask length. Without a netmask the value is a single host: `/32` for IPv4, `/128` for IPv6. With a netmask it can describe a network, and it may keep host bits beyond the netmask, as in `192.168.1.5/24`.

<SqlLogicTest id="reference/sql/types/inet/example_001" />

## Ordering

`INET` values sort the way PostgreSQL sorts them: IPv4 before IPv6, then by the network part (the address with the bits beyond the netmask cleared), then by netmask length, then by the full address. So a value sorts next to the network it belongs to, and a wider network sorts before a narrower one with the same network part.

The same order applies to `<`, `<=`, `>`, `>=`, `BETWEEN`, `ORDER BY`, `min`, `max`, `arg_min`, `arg_max`, `list_min`, `list_max`, `greatest`, `least`, window functions and `ANY`/`ALL` subqueries, and to arrays and rows that contain `INET` values. Equality compares the address and the netmask length, so `10.0.0.1/8` and `10.0.0.2/8` are different values.

<SqlLogicTest id="reference/sql/types/inet/example_002" />

## Containment

`a <<= b` is true when `a` lies within the network `b` or equals it, and `a >>= b` is true when `a` contains `b` or equals it. An IPv4 value is never contained in an IPv6 network, nor the other way around.

<SqlLogicTest id="reference/sql/types/inet/example_003" />

`subnet_contained_by_or_equals(a, b)` is the function form of `a <<= b`, and `subnet_contains_or_equals(a, b)` of `a >>= b`.

`a << b` and `a >> b` are the strict forms: they are false when `a` and `b` have the same network and netmask. `a && b` is true when either network contains the other or they are equal.

<SqlLogicTest id="reference/sql/types/inet/example_009" />

## Bitwise operators

`~ a` inverts every bit of the address and keeps the netmask. `a & b` and `a | b` combine the two addresses bit by bit and take the longer of the two netmasks; both values must be of the same family, otherwise the result is an error. All three return `INET`, also for `CIDR` arguments.

<SqlLogicTest id="reference/sql/types/inet/example_010" />

## Indexing

An [inverted index](../../../search/index.md) over an `INET` column answers equality, `IN`, comparisons, `BETWEEN`, `<<=`, `>>=`, `<<`, `>>` and `&&`. Index the column without a text search dictionary. An expression that returns `INET` or `CIDR`, such as `network(ip)`, can be indexed and searched the same way.

<SqlLogicTest id="reference/sql/types/inet/example_005" />

`>>=` finds the stored networks that contain an address, which suits tables of networks such as routing or geolocation tables.

<SqlLogicTest id="reference/sql/types/inet/example_006" />

## Conversion

A string converts to `INET` when it is a valid address, as in PostgreSQL, and so does a `JSON` or `VARIANT` string. A `STRUCT`, row, `JSON` object or `VARIANT` object converts when its fields `ip_type` (`1` for IPv4, `2` for IPv6), `address` and `mask` form a valid address. `address` is the value as stored, which for IPv6 has its top bit flipped, so an `INET` converted to such a `STRUCT` converts back unchanged. If one of these fields is `NULL`, the result is `NULL`. Any other invalid value is an error; `TRY_CAST` returns `NULL` instead.

A cast to text always writes the netmask, as in PostgreSQL: `'10.0.0.1'::INET::TEXT` is `10.0.0.1/32`, although a query result shows the address as `10.0.0.1`. `host(ip)` returns the address without its netmask.

`to_json`, `row_to_json`, `json_build_object` and a cast to `JSON` write an `INET` or `CIDR` value as a JSON string in the form a query result shows, as in PostgreSQL.

<SqlLogicTest id="reference/sql/types/inet/example_007" />

## CIDR

A `CIDR` value is a network: an `INET` whose bits beyond the netmask are all zero. A string with host bits set, such as `'192.168.1.5/24'`, is an error, and a `CIDR` value always shows its netmask, even `/32` and `/128`. Converting an `INET` to `CIDR` clears the host bits, `network` returns a `CIDR`, and a `CIDR` value is used as an `INET` wherever one is expected. Mixing the two, as in `COALESCE` or `UNION`, gives `INET`. `CIDR` columns sort, compare and are indexed the same way as `INET` columns.

<SqlLogicTest id="reference/sql/types/inet/example_008" />

A `CIDR` string may abbreviate an IPv4 network, as in PostgreSQL: `'10'` and `'10/8'` are `10.0.0.0/8`, and `'192.168'` is `192.168.0.0/24`. Unlike PostgreSQL, `min` and `max` of a `CIDR` column return a `CIDR` value rather than an `INET` one.

## Functions

`host`, `network`, `broadcast`, `netmask`, `hostmask`, `masklen` and `family` take an `INET` value. `set_masklen(ip, n)` sets the netmask length, `abbrev(ip)` returns the shortest text form, `inet_same_family(a, b)` tells whether two values are of the same family, and `inet_merge(a, b)` returns the smallest network that contains both. Adding an integer to an `INET` value, or subtracting one, moves the address, and subtracting one `INET` value from another returns the distance between the two addresses as a `BIGINT`.

`inet_sort_key(ip)` returns a `BLOB` that compares byte by byte in the order described in [Ordering](#ordering). Use it to carry the `INET` order into a context that compares bytes, such as a key built for another system.

<SqlLogicTest id="reference/sql/types/inet/example_004" />
