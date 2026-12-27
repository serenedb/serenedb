---
redirect_from:
    - /docs/sql/functions/array
    - /docs/sql/functions/lambda
    - /docs/sql/functions/list
title: List and array functions
description: "Build, slice, sort, search and aggregate LIST and ARRAY values, and change their elements with lambda functions and list comprehensions."
sidebar_position: 8
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->

These functions work on values of the [`LIST`](../types/arrays-and-lists.md) type. Each of them also takes values of the fixed-size [`ARRAY`](../types/arrays-and-lists.md) type. A few more functions build `ARRAY` values or compute distances and products of them: they are listed under [Array-native functions](#array-native-functions).

Positions in a list start at 1.

<!-- markdownlint-disable MD056 -->

| Function | Description |
| :-- | :-- |
| [`list[index]`](#listindex) | The element at position `index`. |
| [`list[begin[:end][:step]]`](#listbeginendstep) | A part of the list, picked by [slicing](#slicing). |
| [`list1 && list2`](#list_has_anylist1-list2) | Same as `list_has_any`. |
| [`list1 <-> list2`](#list_distancelist1-list2) | Same as `list_distance`. |
| [`list1 <=> list2`](#list_cosine_distancelist1-list2) | Same as `list_cosine_distance`. |
| [`list1 <@ list2`](#list_has_alllist1-list2) | Same as `list_has_all`, with the arguments swapped. |
| [`list1 @> list2`](#list_has_alllist1-list2) | Same as `list_has_all`. |
| <a href="#arg1--arg2"><code>arg1 &#124;&#124; arg2</code></a> | Joins two strings, two lists or two blobs. |
| [`aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-) | Same as `list_aggregate`. |
| [`apply(list, lambda(x))`](#list_transformlist-lambdax) | Same as `list_transform`. |
| [`array_aggr(list, function_name, ...)`](#list_aggregatelist-function_name-) | Same as `list_aggregate`. |
| [`array_aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-) | Same as `list_aggregate`. |
| [`array_append(list, element)`](#list_appendlist-element) | Same as `list_append`. |
| [`array_apply(list, lambda(x))`](#list_transformlist-lambdax) | Same as `list_transform`. |
| [`array_cat(list_1, ..., list_n)`](#list_concatlist_1--list_n) | Same as `list_concat`, but `NULL` when every argument is `NULL`. |
| [`array_concat(list_1, ..., list_n)`](#list_concatlist_1--list_n) | Same as `list_concat`. |
| [`array_contains(list, element)`](#list_containslist-element) | Same as `list_contains`. |
| [`array_cosine_distance(array1, array2)`](#array_cosine_distancearray1-array2) | Cosine distance of two arrays. |
| [`array_cosine_similarity(array1, array2)`](#array_cosine_similarityarray1-array2) | Cosine similarity of two arrays. |
| [`array_cross_product(array, array)`](#array_cross_productarray-array) | Cross product of two arrays of size 3. |
| [`array_distance(array1, array2)`](#array_distancearray1-array2) | Euclidean distance between two arrays. |
| [`array_distinct(list)`](#list_distinctlist) | Same as `list_distinct`. |
| [`array_dot_product(array1, array2)`](#array_inner_productarray1-array2) | Same as `array_inner_product`. |
| [`array_extract(list, index)`](#array_extractlist-index) | The element at position `index`. |
| [`array_filter(list, lambda(x))`](#list_filterlist-lambdax) | Same as `list_filter`. |
| [`array_grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2) | Same as `list_grade_up`. |
| [`array_has(list, element)`](#list_containslist-element) | Same as `list_contains`. |
| [`array_has_all(list1, list2)`](#list_has_alllist1-list2) | Same as `list_has_all`. |
| [`array_has_any(list1, list2)`](#list_has_anylist1-list2) | Same as `list_has_any`. |
| [`array_indexof(list, element)`](#list_positionlist-element) | Same as `list_position`. |
| [`array_inner_product(array1, array2)`](#array_inner_productarray1-array2) | Inner product of two arrays. |
| [`array_intersect(list1, list2)`](#list_intersectlist1-list2) | Same as `list_intersect`. |
| [`array_length(list)`](#lengthlist) | Same as `length`. |
| [`array_negative_dot_product(array1, array2)`](#array_negative_inner_productarray1-array2) | Same as `array_negative_inner_product`. |
| [`array_negative_inner_product(array1, array2)`](#array_negative_inner_productarray1-array2) | Inner product of two arrays, with the sign flipped. |
| [`array_pop_back(list)`](#array_pop_backlist) | The list without its last element. |
| [`array_pop_front(list)`](#array_pop_frontlist) | The list without its first element. |
| [`array_position(list, element)`](#list_positionlist-element) | Same as `list_position`. |
| [`array_prepend(element, list)`](#list_prependelement-list) | Same as `list_prepend`. |
| [`array_push_back(list, element)`](#list_appendlist-element) | Same as `list_append`. |
| [`array_push_front(list, element)`](#array_push_frontlist-element) | The list with `element` added at the start. |
| [`array_reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value) | Same as `list_reduce`. |
| [`array_resize(list, size[[, value]])`](#list_resizelist-size-value) | Same as `list_resize`. |
| [`array_reverse(list)`](#list_reverselist) | Same as `list_reverse`. |
| [`array_reverse_sort(list[, col1])`](#list_reverse_sortlist-col1) | Same as `list_reverse_sort`. |
| [`array_select(value_list, index_list)`](#list_selectvalue_list-index_list) | Same as `list_select`. |
| [`array_slice(list, begin, end)`](#list_slicelist-begin-end) | Same as `list_slice`. |
| [`array_slice(list, begin, end, step)`](#list_slicelist-begin-end-step) | Same as `list_slice`. |
| [`array_sort(list[, col1][, col2])`](#list_sortlist-col1-col2) | Same as `list_sort`. |
| [`array_to_string(list, delimiter[, null_string])`](#array_to_stringlist-delimiter-null_string) | Joins the elements into one string, with `delimiter` between them. |
| [`array_to_string_comma_default(array)`](#array_to_string_comma_defaultarray) | Joins the elements into one string, with a comma between them. |
| [`array_transform(list, lambda(x))`](#list_transformlist-lambdax) | Same as `list_transform`. |
| [`array_unique(list)`](#list_uniquelist) | Same as `list_unique`. |
| [`array_value(arg, ...)`](#array_valuearg-) | Builds an `ARRAY` from the arguments. |
| [`array_where(value_list, mask_list)`](#list_wherevalue_list-mask_list) | Same as `list_where`. |
| [`array_zip(list_1, ..., list_n[, truncate])`](#list_ziplist_1--list_n-truncate) | Same as `list_zip`. |
| [`cardinality(list)`](#cardinalitylist) | The number of elements of the innermost lists. |
| [`char_length(list)`](#lengthlist) | Same as `length`. |
| [`character_length(list)`](#lengthlist) | Same as `length`. |
| [`concat(value, ...)`](#concatvalue-) | Joins strings or lists, skipping `NULL` arguments. |
| [`contains(list, element)`](#containslist-element) | Whether `element` is in the list. |
| [`filter(list, lambda(x))`](#list_filterlist-lambdax) | Same as `list_filter`. |
| [`flatten(nested_list)`](#flattennested_list) | Removes one level of nesting. |
| [`generate_series(start[, stop][, step])`](#generate_seriesstart-stop-step) | One row per value from `start` to `stop`, both included. |
| [`grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2) | Same as `list_grade_up`. |
| [`len(list)`](#lengthlist) | Same as `length`. |
| [`length(list)`](#lengthlist) | Number of elements. |
| [`list_aggr(list, function_name, ...)`](#list_aggregatelist-function_name-) | Same as `list_aggregate`. |
| [`list_aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-) | Runs an aggregate function over the elements. |
| [`list_any_value(list)`](#list_any_valuelist) | `any_value` of the elements. |
| [`list_append(list, element)`](#list_appendlist-element) | The list with `element` added at the end. |
| [`list_apply(list, lambda(x))`](#list_transformlist-lambdax) | Same as `list_transform`. |
| [`list_approx_count_distinct(list)`](#list_approx_count_distinctlist) | `approx_count_distinct` of the elements. |
| [`list_avg(list)`](#list_avglist) | `avg` of the elements. |
| [`list_bit_and(list)`](#list_bit_andlist) | `bit_and` of the elements. |
| [`list_bit_or(list)`](#list_bit_orlist) | `bit_or` of the elements. |
| [`list_bit_xor(list)`](#list_bit_xorlist) | `bit_xor` of the elements. |
| [`list_bool_and(list)`](#list_bool_andlist) | `bool_and` of the elements. |
| [`list_bool_or(list)`](#list_bool_orlist) | `bool_or` of the elements. |
| [`list_cat(list_1, ..., list_n)`](#list_concatlist_1--list_n) | Same as `list_concat`. |
| [`list_concat(list_1, ..., list_n)`](#list_concatlist_1--list_n) | Joins lists, skipping `NULL` arguments. |
| [`list_contains(list, element)`](#list_containslist-element) | Whether `element` is in the list. |
| [`list_cosine_distance(list1, list2)`](#list_cosine_distancelist1-list2) | Cosine distance of two lists. |
| [`list_cosine_similarity(list1, list2)`](#list_cosine_similaritylist1-list2) | Cosine similarity of two lists. |
| [`list_count(list)`](#list_countlist) | `count` of the elements. |
| [`list_distance(list1, list2)`](#list_distancelist1-list2) | Euclidean distance between two lists. |
| [`list_distinct(list)`](#list_distinctlist) | The list without duplicates and `NULL` values. |
| [`list_dot_product(list1, list2)`](#list_inner_productlist1-list2) | Same as `list_inner_product`. |
| [`list_element(list, index)`](#list_extractlist-index) | Same as `list_extract`. |
| [`list_entropy(list)`](#list_entropylist) | `entropy` of the elements. |
| [`list_extract(list, index)`](#list_extractlist-index) | The element at position `index`. |
| [`list_filter(list, lambda(x))`](#list_filterlist-lambdax) | Keeps the elements for which a lambda returns true. |
| [`list_first(list)`](#list_firstlist) | `first` of the elements. |
| [`list_grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2) | The positions of the elements in sorted order. |
| [`list_has(list, element)`](#list_containslist-element) | Same as `list_contains`. |
| [`list_has_all(list1, list2)`](#list_has_alllist1-list2) | Whether every element of `list2` is in `list1`. |
| [`list_has_any(list1, list2)`](#list_has_anylist1-list2) | Whether the two lists share an element. |
| [`list_histogram(list)`](#list_histogramlist) | `histogram` of the elements. |
| [`list_indexof(list, element)`](#list_positionlist-element) | Same as `list_position`. |
| [`list_inner_product(list1, list2)`](#list_inner_productlist1-list2) | Inner product of two lists. |
| [`list_intersect(list1, list2)`](#list_intersectlist1-list2) | The elements found in both lists. |
| [`list_kurtosis(list)`](#list_kurtosislist) | `kurtosis` of the elements. |
| [`list_kurtosis_pop(list)`](#list_kurtosis_poplist) | `kurtosis_pop` of the elements. |
| [`list_last(list)`](#list_lastlist) | `last` of the elements. |
| [`list_mad(list)`](#list_madlist) | `mad` of the elements. |
| [`list_max(list)`](#list_maxlist) | `max` of the elements. |
| [`list_median(list)`](#list_medianlist) | `median` of the elements. |
| [`list_min(list)`](#list_minlist) | `min` of the elements. |
| [`list_mode(list)`](#list_modelist) | `mode` of the elements. |
| [`list_negative_dot_product(list1, list2)`](#list_negative_inner_productlist1-list2) | Same as `list_negative_inner_product`. |
| [`list_negative_inner_product(list1, list2)`](#list_negative_inner_productlist1-list2) | Inner product of two lists, with the sign flipped. |
| [`list_pack(arg, ...)`](#list_valuearg-) | Same as `list_value`. |
| [`list_position(list, element)`](#list_positionlist-element) | Position of `element` in the list. |
| [`list_prepend(element, list)`](#list_prependelement-list) | The list with `element` added at the start. |
| [`list_product(list)`](#list_productlist) | `product` of the elements. |
| [`list_reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value) | Combines the elements into one value with a lambda. |
| [`list_resize(list, size[[, value]])`](#list_resizelist-size-value) | Cuts or pads the list to `size` elements. |
| [`list_reverse(list)`](#list_reverselist) | The elements in reverse order. |
| [`list_reverse_sort(list[, col1])`](#list_reverse_sortlist-col1) | The elements sorted from largest to smallest. |
| [`list_select(value_list, index_list)`](#list_selectvalue_list-index_list) | The elements at the positions in `index_list`. |
| [`list_sem(list)`](#list_semlist) | `sem` of the elements. |
| [`list_skewness(list)`](#list_skewnesslist) | `skewness` of the elements. |
| [`list_slice(list, begin, end)`](#list_slicelist-begin-end) | A part of the list or string, picked by [slicing](#slicing). |
| [`list_slice(list, begin, end, step)`](#list_slicelist-begin-end-step) | A part of the list, taking every `step`-th element. |
| [`list_sort(list[, col1][, col2])`](#list_sortlist-col1-col2) | The elements in sorted order. |
| [`list_stddev_pop(list)`](#list_stddev_poplist) | `stddev_pop` of the elements. |
| [`list_stddev_samp(list)`](#list_stddev_samplist) | `stddev_samp` of the elements. |
| [`list_string_agg(list)`](#list_string_agglist) | `string_agg` of the elements. |
| [`list_sum(list)`](#list_sumlist) | `sum` of the elements. |
| [`list_transform(list, lambda(x))`](#list_transformlist-lambdax) | Applies a lambda to each element. |
| [`list_unique(list)`](#list_uniquelist) | Number of distinct values. |
| [`list_value(arg, ...)`](#list_valuearg-) | Builds a `LIST` from the arguments. |
| [`list_var_pop(list)`](#list_var_poplist) | `var_pop` of the elements. |
| [`list_var_samp(list)`](#list_var_samplist) | `var_samp` of the elements. |
| [`list_where(value_list, mask_list)`](#list_wherevalue_list-mask_list) | Keeps the elements whose mask entry is true. |
| [`list_zip(list_1, ..., list_n[, truncate])`](#list_ziplist_1--list_n-truncate) | Pairs up the elements of several lists as structs. |
| [`range(start[, stop][, step])`](#rangestart-stop-step) | A list of values from `start` up to `stop`, with `stop` left out. |
| [`reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value) | Same as `list_reduce`. |
| [`repeat(list, count)`](#repeatlist-count) | The list repeated `count` times. |
| [`unnest(list)`](#unnestlist) | One row per element. |
| [`unpivot_list(arg, ...)`](#unpivot_listarg-) | Same result as `list_value`. |

<!-- markdownlint-enable MD056 -->

## List functions

### `list[index]`

Returns the element at position `index`. Same as `list_extract`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_index" />

### `list[begin[:end][:step]]`

Returns the part of the list from `begin` to `end`. Negative positions count from the end of the list. The rules are under [Slicing](#slicing). Same as `list_slice`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_slice_bracket" />

### `arg1 || arg2`

Joins two strings, two lists or two blobs. For strings and blobs, a `NULL` operand makes the result `NULL`. For lists, a `NULL` operand is taken as an empty list, so the result is `NULL` only when both operands are `NULL`. The functions [`concat`](text.md#concatvalue-) and [`list_concat`](#list_concatlist_1--list_n) join more than two values.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/string_concat_op_1" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/string_concat_op_2" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/string_concat_op_3" />

### `array_extract(list, index)`

Returns the element at position `index`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_extract" />

### `array_pop_back(list)`

Returns the list with its last element removed.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_pop_back" />

### `array_pop_front(list)`

Returns the list with its first element removed.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_pop_front" />

### `array_push_front(list, element)`

Returns the list with `element` added before the first element.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_push_front" />

### `array_to_string(list, delimiter[, null_string])`

Joins the elements of a list or array into one string, with `delimiter` between them. `NULL` elements are skipped. When `null_string` is given and is not `NULL`, each `NULL` element is written as `null_string` instead. The result is `NULL` when `list` or `delimiter` is `NULL`, and an empty string when no element is left to join. `delimiter` and `null_string` may change from row to row.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_to_string_1" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_to_string_2" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_to_string_3" />

For a nested list, the values of all levels are joined as one sequence. An inner list that is `NULL` adds nothing.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_to_string_4" />

### `array_to_string_comma_default(array)`

Joins the elements of a list or array into one string, with a comma and no space between them.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_to_string_comma_default" />

### `cardinality(list)`

Returns the number of elements in the list. The elements of the lists inside it are counted instead of those lists. For the elements of the list itself, use [`length`](#lengthlist).

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/cardinality" />

### `concat(value, ...)`

Joins any number of strings or lists. `NULL` arguments are skipped. The operator <a href="#arg1--arg2"><code>&#124;&#124;</code></a> joins two values.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/concat_1" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/concat_2" />

### `contains(list, element)`

Returns `true` when `element` is one of the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/contains" />

### `flatten(nested_list)`

Turns a list of lists into one list by removing one level of nesting. More cases are under [Flattening](#flattening).

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/flatten" />

### `generate_series(start[, stop][, step])` {#generate_seriesstart-stop-step}

Returns one row for each value from `start` to `stop`, with `stop` included. To get the values as a list, with `stop` left out, use [`range`](#rangestart-stop-step). More forms are under [Range functions](#range-functions).

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/generate_series" />

### `length(list)`

Returns the number of elements in the list. Aliases: `array_length`, `char_length`, `character_length`, `len`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/length" />

### `list_aggregate(list, function_name, ...)`

Runs the aggregate function named `function_name` over the elements of the list. Details are under [List aggregates](#list-aggregates). Aliases: `aggregate`, `array_aggr`, `array_aggregate`, `list_aggr`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_aggregate" />

### `list_any_value(list)`

Returns the result of the aggregate [`any_value`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_any_value" />

### `list_append(list, element)`

Returns the list with `element` added after the last element. Aliases: `array_append`, `array_push_back`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_append" />

### `list_approx_count_distinct(list)`

Returns the result of the aggregate [`approx_count_distinct`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_approx_count_distinct" />

### `list_avg(list)`

Returns the result of the aggregate [`avg`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_avg" />

### `list_bit_and(list)`

Returns the result of the aggregate [`bit_and`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_bit_and" />

### `list_bit_or(list)`

Returns the result of the aggregate [`bit_or`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_bit_or" />

### `list_bit_xor(list)`

Returns the result of the aggregate [`bit_xor`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_bit_xor" />

### `list_bool_and(list)`

Returns the result of the aggregate [`bool_and`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_bool_and" />

### `list_bool_or(list)`

Returns the result of the aggregate [`bool_or`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_bool_or" />

### `list_concat(list_1, ..., list_n)`

Joins any number of lists into one. `NULL` arguments are skipped. Beside a list of lists, a plain list is added as one more element: `list_concat([[1, 2]], [3, 4])` is `[[1, 2], [3, 4]]`. The operator <a href="#arg1--arg2"><code>&#124;&#124;</code></a> joins two lists. Aliases: `list_cat`, `array_concat` and `array_cat`, which returns `NULL` instead of an empty list when every argument is `NULL`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_concat" />

### `list_contains(list, element)`

Returns `true` when `element` is one of the elements of the list. Aliases: `array_contains`, `array_has`, `list_has`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_contains" />

### `list_cosine_distance(list1, list2)`

Returns the cosine distance of two lists of the same length: 1 minus their cosine similarity. Alias: `<=>`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_cosine_distance" />

### `list_cosine_similarity(list1, list2)`

Returns the cosine similarity of two lists of the same length. Lists of different lengths give an error.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_cosine_similarity" />

### `list_count(list)`

Returns the result of the aggregate [`count`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_count" />

### `list_distance(list1, list2)`

Takes two lists of the same length as the coordinates of two points and returns the Euclidean distance between the points. Alias: `<->`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_distance" />

### `list_distinct(list)`

Returns the list with duplicates and `NULL` values removed. The first of equal elements stays, and the elements keep their order. Alias: `array_distinct`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_distinct" />

### `list_entropy(list)`

Returns the result of the aggregate [`entropy`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_entropy" />

### `list_extract(list, index)`

Returns the element at position `index`. Alias: `list_element`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_extract" />

### `list_filter(list, lambda(x))`

Returns the elements for which the [lambda](#lambda-functions) returns `true`, in their order. The lambda's result must be castable to `BOOLEAN`, and the result has the type of the input list. More examples are under [`list_filter` examples](#list_filter-examples). Aliases: `array_filter`, `filter`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_filter" />

### `list_first(list)`

Returns the result of the aggregate [`first`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_first" />

### `list_grade_up(list[, col1][, col2])`

Sorts like [`list_sort`](#list_sortlist-col1-col2) and takes the same arguments, but returns the original position of each element in place of the element. Aliases: `array_grade_up`, `grade_up`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_grade_up" />

### `list_has_all(list1, list2)`

Returns `true` when each element of `list2` is also in `list1`. `NULL` elements are ignored. Aliases: `<@`, `@>`, `array_has_all`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_has_all" />

### `list_has_any(list1, list2)`

Returns `true` when at least one element is in both lists. `NULL` elements are ignored. Aliases: `&&`, `array_has_any`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_has_any" />

### `list_histogram(list)`

Returns the result of the aggregate [`histogram`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_histogram" />

### `list_inner_product(list1, list2)`

Returns the inner product of two lists of the same length: the sum of the products of the elements at the same position. Alias: `list_dot_product`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_inner_product" />

### `list_intersect(list1, list2)`

Returns the elements that are in both lists, each one once. Alias: `array_intersect`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_intersect" />

### `list_kurtosis(list)`

Returns the result of the aggregate [`kurtosis`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_kurtosis" />

### `list_kurtosis_pop(list)`

Returns the result of the aggregate [`kurtosis_pop`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_kurtosis_pop" />

### `list_last(list)`

Returns the result of the aggregate [`last`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_last" />

### `list_mad(list)`

Returns the result of the aggregate [`mad`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_mad" />

### `list_max(list)`

Returns the result of the aggregate [`max`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_max" />

### `list_median(list)`

Returns the result of the aggregate [`median`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_median" />

### `list_min(list)`

Returns the result of the aggregate [`min`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_min" />

### `list_mode(list)`

Returns the result of the aggregate [`mode`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_mode" />

### `list_negative_inner_product(list1, list2)`

Returns the inner product of two lists of the same length, multiplied by -1. Alias: `list_negative_dot_product`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_negative_inner_product" />

### `list_position(list, element)`

Returns the position of the first occurrence of `element` in the list, or `NULL` when the list does not hold it. Aliases: `array_indexof`, `array_position`, `list_indexof`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_position" />

### `list_prepend(element, list)`

Returns the list with `element` added before the first element. Alias: `array_prepend`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_prepend" />

### `list_product(list)`

Returns the result of the aggregate [`product`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_product" />

<a id="list_reducelist-lambdax-y-initial_value"></a>

### `list_reduce(list, lambda(x,y)[, initial_value])`

Combines all elements into one value. The [lambda](#lambda-functions) gets the result so far and the next element, and returns the new result. With `initial_value`, the first call gets `initial_value` and the first element; without it, the first call gets the first two elements. An empty list gives an error unless `initial_value` is given. More examples are under [`list_reduce` examples](#list_reduce-examples). Aliases: `array_reduce`, `reduce`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_reduce" />

### `list_resize(list, size[[, value]])`

Returns a list of exactly `size` elements: extra elements are cut off, and missing ones are filled with `value`, or with `NULL` when `value` is omitted. Alias: `array_resize`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_resize" />

### `list_reverse(list)`

Returns the elements in reverse order. Alias: `array_reverse`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_reverse" />

### `list_reverse_sort(list[, col1])`

Returns the elements sorted from largest to smallest. The optional argument sets where `NULL` values go, as described under [Sorting lists](#sorting-lists). Alias: `array_reverse_sort`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_reverse_sort" />

### `list_select(value_list, index_list)`

Returns the elements of `value_list` at the positions given in `index_list`, in the order of `index_list`. Alias: `array_select`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_select" />

### `list_sem(list)`

Returns the result of the aggregate [`sem`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_sem" />

### `list_skewness(list)`

Returns the result of the aggregate [`skewness`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_skewness" />

### `list_slice(list, begin, end)`

Returns the part of a list, or of a string, from `begin` to `end`. Negative positions count from the end. The rules are under [Slicing](#slicing). Alias: `array_slice`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_slice_3" />

### `list_slice(list, begin, end, step)`

Works like the three-argument form, but takes only every `step`-th element. Alias: `array_slice`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_slice_4" />

### `list_sort(list[, col1][, col2])`

Returns the elements in sorted order. The optional arguments set the direction and where `NULL` values go, as described under [Sorting lists](#sorting-lists). Alias: `array_sort`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_sort" />

### `list_stddev_pop(list)`

Returns the result of the aggregate [`stddev_pop`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_stddev_pop" />

### `list_stddev_samp(list)`

Returns the result of the aggregate [`stddev_samp`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_stddev_samp" />

### `list_string_agg(list)`

Returns the result of the aggregate [`string_agg`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_string_agg" />

### `list_sum(list)`

Returns the result of the aggregate [`sum`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_sum" />

### `list_transform(list, lambda(x))`

Calls the [lambda](#lambda-functions) on each element and returns the list of results. The element type of the result is the lambda's result type. More examples are under [`list_transform` examples](#list_transform-examples). Aliases: `apply`, `array_apply`, `array_transform`, `list_apply`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_transform" />

### `list_unique(list)`

Returns how many distinct values the list holds. `NULL` is not counted. Alias: `array_unique`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_unique" />

### `list_value(arg, ...)`

Returns a `LIST` made of the arguments. Alias: `list_pack`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_value" />

### `list_var_pop(list)`

Returns the result of the aggregate [`var_pop`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_var_pop" />

### `list_var_samp(list)`

Returns the result of the aggregate [`var_samp`](aggregates.md#general-aggregate-functions) over the elements of the list.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_var_samp" />

### `list_where(value_list, mask_list)`

Uses `mask_list`, a list of `BOOLEAN` values, as a mask: returns the elements of `value_list` whose entry at the same position in `mask_list` is `true`. Alias: `array_where`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_where" />

### `list_zip(list_1, ..., list_n[, truncate])`

Combines n lists position by position into one list of structs, where each struct holds the n elements found at that position. The result is as long as the longest input, and a shorter input fills its fields with `NULL`. With `truncate` set to `true`, the result is as long as the shortest input. Alias: `array_zip`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_zip_1" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_zip_2" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/list_zip_3" />

### `range(start[, stop][, step])` {#rangestart-stop-step}

Returns a list of the values from `start` up to `stop`, with `stop` left out. More forms are under [Range functions](#range-functions).

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/range" />

### `repeat(list, count)`

Returns a list made of `count` copies of the list, one after another.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/repeat" />

### `unnest(list)`

Returns one row per element, removing one level of nesting. It changes the number of rows a query returns. The [`unnest` page](../select/unnest.md) covers it in full.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/unnest" />

### `unpivot_list(arg, ...)`

Returns the same list as `list_value`. `UNPIVOT` queries use it, so its name can show up in their error messages.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/unpivot_list" />

## Array-native functions

The distance and product functions below take two `ARRAY` values or two lists. Both arguments must have the same size, which can be any size unless stated otherwise. An argument that holds a `NULL` element gives an error.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_null_element" />

### `array_cosine_distance(array1, array2)`

Returns the cosine distance of two arrays of the same size: 1 minus their cosine similarity.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_cosine_distance" />

### `array_cosine_similarity(array1, array2)`

Returns the cosine similarity of two arrays of the same size.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_cosine_similarity" />

### `array_cross_product(array, array)`

Returns the cross product of two arrays. Both arrays must have exactly 3 elements.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_cross_product" />

### `array_distance(array1, array2)`

Returns the Euclidean distance between two arrays of the same size.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_distance" />

### `array_inner_product(array1, array2)`

Returns the inner product of two arrays of the same size. Alias: `array_dot_product`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_inner_product" />

### `array_negative_inner_product(array1, array2)`

Returns the inner product of two arrays of the same size, multiplied by -1. Alias: `array_negative_dot_product`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_negative_inner_product" />

### `array_value(arg, ...)`

Returns an `ARRAY` made of the arguments.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/array_value" />

## List operators

Lists support these operators:

<!-- markdownlint-disable MD056 -->

| Operator | Meaning | Example | Result |
| :-- | :-- | :-- | :-- |
| `&&` | [`list_has_any`](#list_has_anylist1-list2): the lists share an element. | `[1, 2, 3] && [3, 9]` | `true` |
| `@>` | [`list_has_all`](#list_has_alllist1-list2): the right list is contained in the left one. | `[1, 2, 3, 4] @> [4, 2]` | `true` |
| `<@` | [`list_has_all`](#list_has_alllist1-list2): the left list is contained in the right one. | `[2, 4] <@ [1, 2, 3, 4]` | `true` |
| <code>&#124;&#124;</code> | Joins two lists like [`list_concat`](#list_concatlist_1--list_n), taking a `NULL` list as empty. | <code>[7, 8] &#124;&#124; [9]</code> | `[7, 8, 9]` |
| `<=>` | [`list_cosine_distance`](#list_cosine_distancelist1-list2). | `[1, 0] <=> [0, 1]` | `1` |
| `<->` | [`list_distance`](#list_distancelist1-list2). | `[0, 0] <-> [3, 4]` | `5` |

<!-- markdownlint-enable MD056 -->

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/operators" />

## List comprehension

A list comprehension builds a list from another one with the syntax `[expression FOR x IN list IF condition]`. The `IF` part is optional and keeps only the elements for which `condition` is true.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_001" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_002" />

A second variable after `FOR` holds the position of the element. Here `x` is the element and `i` is its position:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_003" />

A comprehension `[f(x) FOR x IN l IF g(x)]` returns the same list as filtering with `g` and then transforming with `f`:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_004" />

## Lambda functions

Some list functions take a lambda function as an argument. A lambda is written `lambda ⟨parameter1⟩, ⟨parameter2⟩, ... : ⟨expression⟩`. Parameter names are free to choose. The parameters are written without parentheses. These are all valid lambdas:

- `lambda v: v * 2`
- `lambda name: upper(name)`
- `lambda total, n: total + n`

<a id="scalar-functions-that-accept-lambda-functions"></a>

### Functions that take a lambda

- [`list_transform`](#list_transformlist-lambdax), with the aliases `apply`, `array_apply`, `array_transform` and `list_apply`, changes each element.
- [`list_filter`](#list_filterlist-lambdax), with the aliases `array_filter` and `filter`, keeps some elements.
- [`list_reduce`](#list_reducelist-lambdaxy-initial_value), with the aliases `array_reduce` and `reduce`, combines the elements into one value.

### Nesting lambda functions

Lambda functions can be nested to any depth. This query squares the odd elements of a list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_001" />

This query multiplies each element of the first list by the sum of the second list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_002" />

### Scoping

When a name inside a lambda could mean more than one thing, it is looked up in this order:

- the parameters of the inner lambda
- the parameters of the outer lambda
- column names
- macro parameters

A name with a dot follows the same order: `x.a` is the field `a` of a parameter `x` that has one, and otherwise the column `a` of a table `x`.

In the query below, `x` in the inner lambda is the inner parameter, and the table column is reached through its table name:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_003" />

### Indexes as parameters

Every lambda can take one more parameter that holds the position of the current element, counted from 1. It must be the last parameter, as `i` in `lambda x, i: ...`.

This query keeps the elements that are larger than their position:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_004" />

### Examples

#### `list_transform` examples

Doubling each element; a `NULL` element stays `NULL`:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_005" />

Changing strings:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_006" />

Calling other functions inside the lambda:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_007" />

#### `list_filter` examples

Keeping the negative values:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_008" />

Keeping the values that both 3 and 5 divide:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_009" />

Using a column of `range(...)` inside the lambda, so that each row gets a different list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_010" />

#### `list_reduce` examples

Adding up all elements:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_011" />

Multiplying only the elements of 5 or more:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_012" />

Joining strings:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_013" />

Using the position parameter without an initial value. The first call already gets the second element, so positions start at 2:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_014" />

The same with an initial value. The first call gets the first element, at position 1:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_015" />

With an initial value, an empty list returns the initial value:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_empty" />

### Limitations

A lambda can't hold a subquery:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_016" />

An aggregate or window function in a lambda is computed over the rows of the query, not over the elements of the list, so it can't use the parameters of the lambda:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/lambda_017" />

To aggregate the elements of a list, use [`list_reduce`](#list_reducelist-lambdaxy-initial_value) or a [list aggregate](#list-aggregates).

## Range functions

Two functions produce a series of values: [`range(start, stop, step)`](#range) and [`generate_series(start, stop, step)`](#generate_series). Both have shorter forms where `start` and `step` take default values. `range` returns a list that leaves out `stop`. `generate_series` returns one row per value and includes `stop`.

### `range`

`range` returns a list of the values from `start` up to `stop`. `start` is in the list and `stop` is not. `start` defaults to 0 and `step` to 1. It has three forms, by number of arguments.

#### `range(stop)`

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_005" />

#### `range(start, stop)`

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_006" />

#### `range(start, stop, step)` {#range-with-step}

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_007" />

### `generate_series`

`generate_series` returns one row for each value from `start` to `stop`, both included. `start` defaults to 0 and `step` to 1.

A `generate_series` call can't be passed to most functions that expect a list, such as `len` and `list_sum`: they give an error. Use `range` for those, or gather the rows into a list with `ARRAY(SELECT generate_series(2, 5))`. `list_transform`, `list_filter` and list comprehensions do accept `generate_series`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/generate_series_as_list" />

It has three forms, by number of arguments.

#### `generate_series(stop)`

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_008" />

#### `generate_series(start, stop)`

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_009" />

#### `generate_series(start, stop, step)` {#generate_series-with-step}

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_010" />

#### `generate_subscripts(arr, dim)`

`generate_subscripts(arr, dim)` returns one row for each position along dimension `dim` of the array `arr`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_011" />

### Date ranges

`range` and `generate_series` also produce series of `TIMESTAMP` and `TIMESTAMP WITH TIME ZONE` values. For these types, `stop` and `step` have no default and must be given; `DATE` arguments give `TIMESTAMP` values.

#### `range` for date ranges

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_012" />

#### `generate_series` for date ranges

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_013" />

## Slicing

[`list_slice`](#list_slicelist-begin-end) returns a part of a list. It is written in any of these forms:

- `list_slice(list, begin, end)` or `array_slice(list, begin, end)`
- `list_slice(list, begin, end, step)` or `array_slice(list, begin, end, step)`
- `list[begin:end]` or `list[begin:end:step]`

The arguments:

- `list` is the list to take a part from.
- `begin` is the position of the first element to include.
    - A negative `begin` counts from the end of the list. If it reaches past the first element, the slice starts at the first element.
    - A `begin` beyond the length of the list gives an empty list.
    - In the bracket form, leaving `begin` out starts the slice at the first element.
- `end` is the position of the last element to include.
    - A negative `end` counts from the end of the list.
    - An `end` beyond the length of the list stops the slice at the last element.
    - An `end` before `begin` gives an empty list.
    - In the bracket form, leaving `end` out runs the slice to the last element. To leave `end` out and still give a `step`, write `-` in place of `end`.
- `step` is optional and sets the distance between the elements taken.
    - A negative `step` walks the list backwards: `begin` and `end` swap roles.
    - A `step` of 0 is not allowed.

Examples:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_014" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_015" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_016" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_017" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_018" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_019" />

Negative and out-of-range positions:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/slice_negative" />

## List aggregates

[`list_aggregate`](#list_aggregatelist-function_name-) runs any aggregate function over the elements of a list. The first argument is the list, or a list column. The second is the name of the aggregate function, such as `min`, `histogram` or `sum`.

Any further arguments go to the aggregate function as its own extra arguments, after the list elements.

Aggregates that depend on order see the elements in list order. `list_aggregate` does not take the `ORDER BY`, `DISTINCT` and `FILTER` clauses. To get the same effect, prepare the list first with `list_sort`, `list_grade_up`, `list_select`, `list_distinct` or `list_filter`.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_020" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_021" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_022" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_023" />

### `list_*` rewrite functions

Short forms exist for many aggregates. Each takes just the list, and gives the same result as `list_aggregate` with that aggregate's name: `list_avg`, `list_var_samp`, `list_var_pop`, `list_stddev_pop`, `list_stddev_samp`, `list_sem`, `list_approx_count_distinct`, `list_bit_xor`, `list_bit_or`, `list_bit_and`, `list_bool_and`, `list_bool_or`, `list_count`, `list_entropy`, `list_last`, `list_first`, `list_kurtosis`, `list_kurtosis_pop`, `list_min`, `list_max`, `list_product`, `list_skewness`, `list_sum`, `list_string_agg`, `list_mode`, `list_median`, `list_mad` and `list_histogram`. Each one has its own section under [List functions](#list-functions).

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_024" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_025" />

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_026" />

#### `array_to_string`

[`array_to_string`](#array_to_stringlist-delimiter-null_string) joins the elements into a string with a delimiter.

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_027" />

For a list that is not nested and holds at least one non-`NULL` element, `string_agg` through `list_aggr` gives the same string:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_028" />

## Sorting lists

`list_sort` sorts the elements of a list from smallest to largest or the other way round, and lets you choose whether `NULL` values go first or last. It compares values, nested ones included, exactly as `ORDER BY` does.

Without extra arguments, the order is `ASC NULLS LAST`: smallest value first, `NULL` values at the end. The settings `default_order` and `default_null_order` change these defaults, as described under [`NULL` order modifier](../select/index.md#null-order-modifier).

`list_sort` takes two optional arguments after the list. The first is the direction, `'ASC'` or `'DESC'`. The second is the place of `NULL` values, `'NULLS FIRST'` or `'NULLS LAST'`. Both can be `BOOLEAN` constants instead, as in PostgreSQL: `array_sort(list, true)` sorts from largest to smallest, and `array_sort(list, true, false)` puts `NULL` values last.

With no optional arguments, both defaults apply:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_029" />

With a direction only, `NULL` values follow the `default_null_order` setting:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_031" />

With a direction and a `NULL` order:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_033" />

`list_reverse_sort` takes one optional argument, the place of `NULL` values: `'NULLS FIRST'` or `'NULLS LAST'`.

With the default `NULL` order:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_035" />

With a `NULL` order given:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_037" />

## Flattening

`flatten` takes a list of lists and joins the inner lists end to end into one list. It removes only one level of nesting per call.

A list of lists becomes a single list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_039" />

With deeper nesting, only the outer level goes away:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_040" />

The argument is meant to be a list of lists. Empty lists and `NULL` values give these results.

An empty list gives an empty list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_041" />

A `NULL` argument gives `NULL`:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_042" />

A list holding only `NULL` gives an empty list:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_043" />

An inner list that holds only `NULL` is kept as it is. Compare with the previous example, which has one pair of brackets less:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_044" />

Inner lists holding only `NULL` are still joined. `flatten` keeps duplicates; use `list_distinct` to remove them:

<SqlLogicTest id="reference/sql/functions/lists-and-arrays/example_045" />

## Related functions

- The [aggregate functions](aggregates.md) `list` and `histogram` return a list and a list of structs.
- The [`unnest` function](../select/unnest.md) turns a list into rows, one level at a time.
