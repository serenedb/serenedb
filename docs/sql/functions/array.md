---
title: "Array Functions: cosine similarity and distances"
sidebar_label: Array Functions
description: "Compute the cosine similarity, distance or inner product of two ARRAY values in SQL. Every LIST function also accepts the ARRAY type."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

All [`LIST` functions](../../sql/functions/list.md) work with the [`ARRAY` data type](../../sql/data_types/array.md). Additionally, several `ARRAY`-native functions are also supported.

## Array-Native Functions

<!-- markdownlint-disable MD056 -->

| Function                                                                                     | Description                                                                                                                                                                                    |
| :------------------------------------------------------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`array_cosine_distance(array1, array2)`](#array_cosine_distancearray1-array2)               | Computes the cosine distance between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.        |
| [`array_cosine_similarity(array1, array2)`](#array_cosine_similarityarray1-array2)           | Computes the cosine similarity between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.      |
| [`array_cross_product(array, array)`](#array_cross_productarray-array)                       | Computes the cross product of two arrays of size 3. The array elements cannot be `NULL`.                                                                                                       |
| [`array_distance(array1, array2)`](#array_distancearray1-array2)                             | Computes the distance between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.               |
| [`array_dot_product(array1, array2)`](#array_inner_productarray1-array2)                     | Alias for `array_inner_product`.                                                                                                                                                               |
| [`array_inner_product(array1, array2)`](#array_inner_productarray1-array2)                   | Computes the inner product between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.          |
| [`array_negative_dot_product(array1, array2)`](#array_negative_inner_productarray1-array2)   | Alias for `array_negative_inner_product`.                                                                                                                                                      |
| [`array_negative_inner_product(array1, array2)`](#array_negative_inner_productarray1-array2) | Computes the negative inner product between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments. |
| [`array_value(arg, ...)`](#array_valuearg-)                                                  | Creates an `ARRAY` containing the argument values.                                                                                                                                             |

<!-- markdownlint-enable MD056 -->

#### `array_cosine_distance(array1, array2)`

Computes the cosine distance between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.

<SqlLogicTest id="sql/functions/array/array_cosine_distance" />

#### `array_cosine_similarity(array1, array2)`

Computes the cosine similarity between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.

<SqlLogicTest id="sql/functions/array/array_cosine_similarity" />

#### `array_cross_product(array, array)`

Computes the cross product of two arrays of size 3. The array elements cannot be `NULL`.

<SqlLogicTest id="sql/functions/array/array_cross_product" />

#### `array_distance(array1, array2)`

Computes the distance between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments.

<SqlLogicTest id="sql/functions/array/array_distance" />

#### `array_inner_product(array1, array2)`

Computes the inner product between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments. Alias: `array_dot_product`.

<SqlLogicTest id="sql/functions/array/array_inner_product" />

#### `array_negative_inner_product(array1, array2)`

Computes the negative inner product between two arrays of the same size. The array elements cannot be `NULL`. The arrays can have any size as long as the size is the same for both arguments. Alias: `array_negative_dot_product`.

<SqlLogicTest id="sql/functions/array/array_negative_inner_product" />

#### `array_value(arg, ...)`

Creates an `ARRAY` containing the argument values.

<SqlLogicTest id="sql/functions/array/array_value" />
