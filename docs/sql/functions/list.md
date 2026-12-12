---
title: "List Functions: slice, sort and aggregate lists"
sidebar_label: List Functions
description: "Slice, sort and aggregate LIST values in SQL. Build lists with range, transform them with list comprehensions, and get a row per value with generate_series."
split: headings
---

import SqlLogicTest from "@site/src/components/SqlLogicTest";

<!-- markdownlint-disable MD001 -->
<!-- markdownlint-disable MD056 -->

| Function                                                                                      | Description                                                                                                                                                                                                                                                                                                                                |
| :-------------------------------------------------------------------------------------------- | :----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`list[index]`](#listindex)                                                                   | Extracts a single list element using a (1-based) `index`.                                                                                                                                                                                                                                                                                  |
| [`list[begin[:end][:step]]`](#listbeginendstep)                                               | Extracts a sublist using [slice conventions](../../sql/functions/list.md#slicing). Negative values are accepted.                                                                                                                                                                                                                           |
| [`list1 && list2`](#list_has_anylist1-list2)                                                  | Alias for `list_has_any`.                                                                                                                                                                                                                                                                                                                  |
| [`list1 <-> list2`](#list_distancelist1-list2)                                                | Alias for `list_distance`.                                                                                                                                                                                                                                                                                                                 |
| [`list1 <=> list2`](#list_cosine_distancelist1-list2)                                         | Alias for `list_cosine_distance`.                                                                                                                                                                                                                                                                                                          |
| [`list1 <@ list2`](#list_has_alllist1-list2)                                                  | Alias for `list_has_all`.                                                                                                                                                                                                                                                                                                                  |
| [`list1 @> list2`](#list_has_alllist1-list2)                                                  | Alias for `list_has_all`.                                                                                                                                                                                                                                                                                                                  |
| <a href="#arg1--arg2"><code>arg1 &#124;&#124; arg2</code></a>                                 | Concatenates two strings, lists, or blobs. A `NULL` string or blob makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](../../reference/sql/functions/text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](../../sql/functions/list.md#list_concatlist_1--list_n).                                                                               |
| [`aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-)                   | Alias for `list_aggregate`.                                                                                                                                                                                                                                                                                                                |
| [`apply(list, lambda(x))`](#list_transformlist-lambdax)                                       | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`array_aggr(list, function_name, ...)`](#list_aggregatelist-function_name-)                  | Alias for `list_aggregate`.                                                                                                                                                                                                                                                                                                                |
| [`array_aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-)             | Alias for `list_aggregate`.                                                                                                                                                                                                                                                                                                                |
| [`array_append(list, element)`](#list_appendlist-element)                                     | Alias for `list_append`.                                                                                                                                                                                                                                                                                                                   |
| [`array_apply(list, lambda(x))`](#list_transformlist-lambdax)                                 | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`array_cat(list_1, ..., list_n)`](#list_concatlist_1--list_n)                                | Alias for `list_concat`.                                                                                                                                                                                                                                                                                                                   |
| [`array_concat(list_1, ..., list_n)`](#list_concatlist_1--list_n)                             | Alias for `list_concat`.                                                                                                                                                                                                                                                                                                                   |
| [`array_contains(list, element)`](#list_containslist-element)                                 | Alias for `list_contains`.                                                                                                                                                                                                                                                                                                                 |
| [`array_distinct(list)`](#list_distinctlist)                                                  | Alias for `list_distinct`.                                                                                                                                                                                                                                                                                                                 |
| [`array_extract(list, index)`](#array_extractlist-index)                                      | Extracts the `index`th (1-based) value from the `list`.                                                                                                                                                                                                                                                                                    |
| [`array_filter(list, lambda(x))`](#list_filterlist-lambdax)                                   | Alias for `list_filter`.                                                                                                                                                                                                                                                                                                                   |
| [`array_grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2)                        | Alias for `list_grade_up`.                                                                                                                                                                                                                                                                                                                 |
| [`array_has(list, element)`](#list_containslist-element)                                      | Alias for `list_contains`.                                                                                                                                                                                                                                                                                                                 |
| [`array_has_all(list1, list2)`](#list_has_alllist1-list2)                                     | Alias for `list_has_all`.                                                                                                                                                                                                                                                                                                                  |
| [`array_has_any(list1, list2)`](#list_has_anylist1-list2)                                     | Alias for `list_has_any`.                                                                                                                                                                                                                                                                                                                  |
| [`array_indexof(list, element)`](#list_positionlist-element)                                  | Alias for `list_position`.                                                                                                                                                                                                                                                                                                                 |
| [`array_intersect(list1, list2)`](#list_intersectlist1-list2)                                 | Alias for `list_intersect`.                                                                                                                                                                                                                                                                                                                |
| [`array_length(list)`](#lengthlist)                                                           | Alias for `length`.                                                                                                                                                                                                                                                                                                                        |
| [`array_pop_back(list)`](#array_pop_backlist)                                                 | Returns the `list` without the last element.                                                                                                                                                                                                                                                                                               |
| [`array_pop_front(list)`](#array_pop_frontlist)                                               | Returns the `list` without the first element.                                                                                                                                                                                                                                                                                              |
| [`array_position(list, element)`](#list_positionlist-element)                                 | Alias for `list_position`.                                                                                                                                                                                                                                                                                                                 |
| [`array_prepend(element, list)`](#list_prependelement-list)                                   | Alias for `list_prepend`.                                                                                                                                                                                                                                                                                                                  |
| [`array_push_back(list, element)`](#list_appendlist-element)                                  | Alias for `list_append`.                                                                                                                                                                                                                                                                                                                   |
| [`array_push_front(list, element)`](#array_push_frontlist-element)                            | Prepends `element` to `list`.                                                                                                                                                                                                                                                                                                              |
| [`array_reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value) | Alias for `list_reduce`.                                                                                                                                                                                                                                                                                                                   |
| [`array_resize(list, size[[, value]])`](#list_resizelist-size-value)                          | Alias for `list_resize`.                                                                                                                                                                                                                                                                                                                   |
| [`array_reverse(list)`](#list_reverselist)                                                    | Alias for `list_reverse`.                                                                                                                                                                                                                                                                                                                  |
| [`array_reverse_sort(list[, col1])`](#list_reverse_sortlist-col1)                             | Alias for `list_reverse_sort`.                                                                                                                                                                                                                                                                                                             |
| [`array_select(value_list, index_list)`](#list_selectvalue_list-index_list)                   | Alias for `list_select`.                                                                                                                                                                                                                                                                                                                   |
| [`array_slice(list, begin, end)`](#list_slicelist-begin-end)                                  | Alias for `list_slice`.                                                                                                                                                                                                                                                                                                                    |
| [`array_slice(list, begin, end, step)`](#list_slicelist-begin-end-step)                       | Alias for `list_slice`.                                                                                                                                                                                                                                                                                                                    |
| [`array_sort(list[, col1][, col2])`](#list_sortlist-col1-col2)                                | Alias for `list_sort`.                                                                                                                                                                                                                                                                                                                     |
| [`array_to_string(list, delimiter[, null_string])`](#array_to_stringlist-delimiter-null_string) | Concatenates list/array elements using `delimiter`, writing `NULL` elements as `null_string`.                                                                                                                                                                                                                                                                            |
| [`array_to_string_comma_default(array)`](#array_to_string_comma_defaultarray)                 | Concatenates list/array elements with a comma delimiter.                                                                                                                                                                                                                                                                                   |
| [`array_transform(list, lambda(x))`](#list_transformlist-lambdax)                             | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`array_unique(list)`](#list_uniquelist)                                                      | Alias for `list_unique`.                                                                                                                                                                                                                                                                                                                   |
| [`array_where(value_list, mask_list)`](#list_wherevalue_list-mask_list)                       | Alias for `list_where`.                                                                                                                                                                                                                                                                                                                    |
| [`array_zip(list_1, ..., list_n[, truncate])`](#list_ziplist_1--list_n-truncate)              | Alias for `list_zip`.                                                                                                                                                                                                                                                                                                                      |
| [`char_length(list)`](#lengthlist)                                                            | Alias for `length`.                                                                                                                                                                                                                                                                                                                        |
| [`character_length(list)`](#lengthlist)                                                       | Alias for `length`.                                                                                                                                                                                                                                                                                                                        |
| [`concat(value, ...)`](#concatvalue-)                                                         | Concatenates multiple strings or lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>.                                                                                                                                                                                                  |
| [`contains(list, element)`](#containslist-element)                                            | Returns `true` if the `list` contains the `element`.                                                                                                                                                                                                                                                                                       |
| [`filter(list, lambda(x))`](#list_filterlist-lambdax)                                         | Alias for `list_filter`.                                                                                                                                                                                                                                                                                                                   |
| [`flatten(nested_list)`](#flattennested_list)                                                 | [Flattens](#flattening) a nested list by one level.                                                                                                                                                                                                                                                                                        |
| [`generate_series(start[, stop][, step])`](#generate_seriesstart-stop-step)                   | Returns a row for each value from `start` to `stop`, with `stop` included.                                                                                                                                                                                                                                                     |
| [`grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2)                              | Alias for `list_grade_up`.                                                                                                                                                                                                                                                                                                                 |
| [`len(list)`](#lengthlist)                                                                    | Alias for `length`.                                                                                                                                                                                                                                                                                                                        |
| [`length(list)`](#lengthlist)                                                                 | Returns the length of the `list`.                                                                                                                                                                                                                                                                                                          |
| [`list_aggr(list, function_name, ...)`](#list_aggregatelist-function_name-)                   | Alias for `list_aggregate`.                                                                                                                                                                                                                                                                                                                |
| [`list_aggregate(list, function_name, ...)`](#list_aggregatelist-function_name-)              | Executes the aggregate function `function_name` on the elements of `list`. See the [List Aggregates](#list-aggregates) section for more details.                                                                                                                                                                                           |
| [`list_any_value(list)`](#list_any_valuelist)                                                 | Applies aggregate function [`any_value`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                               |
| [`list_append(list, element)`](#list_appendlist-element)                                      | Appends `element` to `list`.                                                                                                                                                                                                                                                                                                               |
| [`list_apply(list, lambda(x))`](#list_transformlist-lambdax)                                  | Alias for `list_transform`.                                                                                                                                                                                                                                                                                                                |
| [`list_approx_count_distinct(list)`](#list_approx_count_distinctlist)                         | Applies aggregate function [`approx_count_distinct`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                   |
| [`list_avg(list)`](#list_avglist)                                                             | Applies aggregate function [`avg`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_bit_and(list)`](#list_bit_andlist)                                                     | Applies aggregate function [`bit_and`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_bit_or(list)`](#list_bit_orlist)                                                       | Applies aggregate function [`bit_or`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                  |
| [`list_bit_xor(list)`](#list_bit_xorlist)                                                     | Applies aggregate function [`bit_xor`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_bool_and(list)`](#list_bool_andlist)                                                   | Applies aggregate function [`bool_and`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                |
| [`list_bool_or(list)`](#list_bool_orlist)                                                     | Applies aggregate function [`bool_or`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_cat(list_1, ..., list_n)`](#list_concatlist_1--list_n)                                 | Alias for `list_concat`.                                                                                                                                                                                                                                                                                                                   |
| [`list_concat(list_1, ..., list_n)`](#list_concatlist_1--list_n)                              | Concatenates lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>.                                                                                                                                                                                                                      |
| [`list_contains(list, element)`](#list_containslist-element)                                  | Returns true if the list contains the element.                                                                                                                                                                                                                                                                                             |
| [`list_cosine_distance(list1, list2)`](#list_cosine_distancelist1-list2)                      | Computes the cosine distance between two same-sized lists.                                                                                                                                                                                                                                                                                 |
| [`list_cosine_similarity(list1, list2)`](#list_cosine_similaritylist1-list2)                  | Computes the cosine similarity between two same-sized lists.                                                                                                                                                                                                                                                                               |
| [`list_count(list)`](#list_countlist)                                                         | Applies aggregate function [`count`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                   |
| [`list_distance(list1, list2)`](#list_distancelist1-list2)                                    | Calculates the Euclidean distance between two points with coordinates given in two inputs lists of equal length.                                                                                                                                                                                                                           |
| [`list_distinct(list)`](#list_distinctlist)                                                   | Removes all duplicates and `NULL` values from a list. Does not preserve the original order.                                                                                                                                                                                                                                                |
| [`list_dot_product(list1, list2)`](#list_inner_productlist1-list2)                            | Alias for `list_inner_product`.                                                                                                                                                                                                                                                                                                            |
| [`list_element(list, index)`](#list_extractlist-index)                                        | Alias for `list_extract`.                                                                                                                                                                                                                                                                                                                  |
| [`list_entropy(list)`](#list_entropylist)                                                     | Applies aggregate function [`entropy`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_extract(list, index)`](#list_extractlist-index)                                        | Extract the `index`th (1-based) value from the list.                                                                                                                                                                                                                                                                                       |
| [`list_filter(list, lambda(x))`](#list_filterlist-lambdax)                                    | Constructs a list from those elements of the input `list` for which the `lambda` function returns `true`. SereneDB must be able to cast the `lambda` function's return type to `BOOL`. The return type of `list_filter` is the same as the input list's. See [`list_filter` examples](../../sql/functions/lambda.md#list_filter-examples). |
| [`list_first(list)`](#list_firstlist)                                                         | Applies aggregate function [`first`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                   |
| [`list_grade_up(list[, col1][, col2])`](#list_grade_uplist-col1-col2)                         | Works like [`list_sort`](#list_sortlist-col1-col2), but the results are the indexes that correspond to the position in the original list instead of the actual values.                                                                                                                                                                     |
| [`list_has(list, element)`](#list_containslist-element)                                       | Alias for `list_contains`.                                                                                                                                                                                                                                                                                                                 |
| [`list_has_all(list1, list2)`](#list_has_alllist1-list2)                                      | Returns true if all elements of list2 are in list1. NULLs are ignored.                                                                                                                                                                                                                                                                     |
| [`list_has_any(list1, list2)`](#list_has_anylist1-list2)                                      | Returns true if the lists have any element in common. NULLs are ignored.                                                                                                                                                                                                                                                                   |
| [`list_histogram(list)`](#list_histogramlist)                                                 | Applies aggregate function [`histogram`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                               |
| [`list_indexof(list, element)`](#list_positionlist-element)                                   | Alias for `list_position`.                                                                                                                                                                                                                                                                                                                 |
| [`list_inner_product(list1, list2)`](#list_inner_productlist1-list2)                          | Computes the inner product between two same-sized lists.                                                                                                                                                                                                                                                                                   |
| [`list_intersect(list1, list2)`](#list_intersectlist1-list2)                                  | Returns a list of all the elements that exist in both `list1` and `list2`, without duplicates.                                                                                                                                                                                                                                             |
| [`list_kurtosis(list)`](#list_kurtosislist)                                                   | Applies aggregate function [`kurtosis`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                |
| [`list_kurtosis_pop(list)`](#list_kurtosis_poplist)                                           | Applies aggregate function [`kurtosis_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                            |
| [`list_last(list)`](#list_lastlist)                                                           | Applies aggregate function [`last`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                    |
| [`list_mad(list)`](#list_madlist)                                                             | Applies aggregate function [`mad`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_max(list)`](#list_maxlist)                                                             | Applies aggregate function [`max`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_median(list)`](#list_medianlist)                                                       | Applies aggregate function [`median`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                  |
| [`list_min(list)`](#list_minlist)                                                             | Applies aggregate function [`min`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_mode(list)`](#list_modelist)                                                           | Applies aggregate function [`mode`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                    |
| [`list_negative_dot_product(list1, list2)`](#list_negative_inner_productlist1-list2)          | Alias for `list_negative_inner_product`.                                                                                                                                                                                                                                                                                                   |
| [`list_negative_inner_product(list1, list2)`](#list_negative_inner_productlist1-list2)        | Computes the negative inner product between two same-sized lists.                                                                                                                                                                                                                                                                          |
| [`list_pack(arg, ...)`](#list_valuearg-)                                                      | Alias for `list_value`.                                                                                                                                                                                                                                                                                                                    |
| [`list_position(list, element)`](#list_positionlist-element)                                  | Returns the index of the `element` if the `list` contains the `element`. If the `element` is not found, it returns `NULL`.                                                                                                                                                                                                                 |
| [`list_prepend(element, list)`](#list_prependelement-list)                                    | Prepends `element` to `list`.                                                                                                                                                                                                                                                                                                              |
| [`list_product(list)`](#list_productlist)                                                     | Applies aggregate function [`product`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value)  | Reduces all elements of the input `list` into a single scalar value by executing the `lambda` function on a running result and the next list element. The `lambda` function has an optional `initial_value` argument. See [`list_reduce` examples](../../sql/functions/lambda.md#list_reduce-examples).                                    |
| [`list_resize(list, size[[, value]])`](#list_resizelist-size-value)                           | Resizes the `list` to contain `size` elements. Initializes new elements with `value` or `NULL` if `value` is not set.                                                                                                                                                                                                                      |
| [`list_reverse(list)`](#list_reverselist)                                                     | Reverses the `list`.                                                                                                                                                                                                                                                                                                                       |
| [`list_reverse_sort(list[, col1])`](#list_reverse_sortlist-col1)                              | Sorts the elements of the list in reverse order. See the [Sorting Lists](#sorting-lists) section for more details about sorting order and `NULL` values.                                                                                                                                                                                   |
| [`list_select(value_list, index_list)`](#list_selectvalue_list-index_list)                    | Returns a list based on the elements selected by the `index_list`.                                                                                                                                                                                                                                                                         |
| [`list_sem(list)`](#list_semlist)                                                             | Applies aggregate function [`sem`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_skewness(list)`](#list_skewnesslist)                                                   | Applies aggregate function [`skewness`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                |
| [`list_slice(list, begin, end)`](#list_slicelist-begin-end)                                   | Extracts a sublist or substring using [slice conventions](../../sql/functions/list.md#slicing). Negative values are accepted.                                                                                                                                                                                                              |
| [`list_slice(list, begin, end, step)`](#list_slicelist-begin-end-step)                        | list_slice with added step feature.                                                                                                                                                                                                                                                                                                        |
| [`list_sort(list[, col1][, col2])`](#list_sortlist-col1-col2)                                 | Sorts the elements of the list. See the [Sorting Lists](#sorting-lists) section for more details about sorting order and `NULL` values.                                                                                                                                                                                                    |
| [`list_stddev_pop(list)`](#list_stddev_poplist)                                               | Applies aggregate function [`stddev_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                              |
| [`list_stddev_samp(list)`](#list_stddev_samplist)                                             | Applies aggregate function [`stddev_samp`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                             |
| [`list_string_agg(list)`](#list_string_agglist)                                               | Applies aggregate function [`string_agg`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                              |
| [`list_sum(list)`](#list_sumlist)                                                             | Applies aggregate function [`sum`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                     |
| [`list_transform(list, lambda(x))`](#list_transformlist-lambdax)                              | Returns a list that is the result of applying the `lambda` function to each element of the input `list`. The return type is defined by the return type of the `lambda` function. See [`list_transform` examples](../../sql/functions/lambda.md#list_transform-examples).                                                                   |
| [`list_unique(list)`](#list_uniquelist)                                                       | Counts the unique elements of a `list`.                                                                                                                                                                                                                                                                                                    |
| [`list_value(arg, ...)`](#list_valuearg-)                                                     | Creates a LIST containing the argument values.                                                                                                                                                                                                                                                                                             |
| [`list_var_pop(list)`](#list_var_poplist)                                                     | Applies aggregate function [`var_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                 |
| [`list_var_samp(list)`](#list_var_samplist)                                                   | Applies aggregate function [`var_samp`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.                                                                                                                                                                                                                |
| [`list_where(value_list, mask_list)`](#list_wherevalue_list-mask_list)                        | Returns a list with the `BOOLEAN`s in `mask_list` applied as a mask to the `value_list`.                                                                                                                                                                                                                                                   |
| [`list_zip(list_1, ..., list_n[, truncate])`](#list_ziplist_1--list_n-truncate)               | Zips n `LIST`s to a new `LIST` whose length will be that of the longest list. Its elements are structs of n elements from each list `list_1`, …, `list_n`, missing elements are replaced with `NULL`. If `truncate` is set, all lists are truncated to the smallest list length.                                                           |
| [`range(start[, stop][, step])`](#rangestart-stop-step)                                       | Creates a list of values between `start` and `stop` - the stop parameter is exclusive.                                                                                                                                                                                                                                                     |
| [`reduce(list, lambda(x,y)[, initial_value])`](#list_reducelist-lambdaxy-initial_value)       | Alias for `list_reduce`.                                                                                                                                                                                                                                                                                                                   |
| [`repeat(list, count)`](#repeatlist-count)                                                    | Repeats the `list` `count` number of times.                                                                                                                                                                                                                                                                                                |
| [`unnest(list)`](#unnestlist)                                                                 | Unnests a list by one level. Note that this is a special function that alters the cardinality of the result. See the [unnest page](../../reference/sql/select/unnest.md) for more details.                                                                                                                                                     |
| [`unpivot_list(arg, ...)`](#unpivot_listarg-)                                                 | Identical to list_value, but generated as part of unpivot for better error messages.                                                                                                                                                                                                                                                       |

<!-- markdownlint-enable MD056 -->

#### `list[index]`

Extracts a single list element using a (1-based) `index`. Alias: `list_extract`.

<SqlLogicTest id="sql/functions/list/list_index" />

#### `list[begin[:end][:step]]`

Extracts a sublist using [slice conventions](../../sql/functions/list.md#slicing). Negative values are accepted. Alias: `list_slice`.

<SqlLogicTest id="sql/functions/list/list_slice_bracket" />

#### `arg1 || arg2`

Concatenates two strings, lists, or blobs. A `NULL` string or blob makes the result `NULL`; a `NULL` list counts as an empty one, so a list result is `NULL` only when every input is `NULL`. See also [`concat(arg1, arg2, ...)`](../../reference/sql/functions/text.md#concatvalue-) and [`list_concat(list1, list2, ...)`](../../sql/functions/list.md#list_concatlist_1--list_n).

<SqlLogicTest id="sql/functions/list/string_concat_op_1" />

<SqlLogicTest id="sql/functions/list/string_concat_op_2" />

<SqlLogicTest id="sql/functions/list/string_concat_op_3" />

#### `array_extract(list, index)`

Extracts the `index`th (1-based) value from the `list`.

<SqlLogicTest id="sql/functions/list/array_extract" />

#### `array_pop_back(list)`

Returns the `list` without the last element.

<SqlLogicTest id="sql/functions/list/array_pop_back" />

#### `array_pop_front(list)`

Returns the `list` without the first element.

<SqlLogicTest id="sql/functions/list/array_pop_front" />

#### `array_push_front(list, element)`

Prepends `element` to `list`.

<SqlLogicTest id="sql/functions/list/array_push_front" />

#### `array_to_string(list, delimiter[, null_string])`

Concatenates list/array elements using `delimiter`. `NULL` elements are left out, or written as `null_string` when it is given and not `NULL`. The result is `NULL` when `list` or `delimiter` is `NULL`, and an empty string when no element is left. `delimiter` and `null_string` can differ from row to row.

<SqlLogicTest id="sql/functions/list/array_to_string_1" />

<SqlLogicTest id="sql/functions/list/array_to_string_2" />

<SqlLogicTest id="sql/functions/list/array_to_string_3" />

The values of a nested list are joined as one sequence, whatever its depth. An inner list that is `NULL` has no values.

<SqlLogicTest id="sql/functions/list/array_to_string_4" />

#### `array_to_string_comma_default(array)`

Concatenates list/array elements with a comma delimiter.

<SqlLogicTest id="sql/functions/list/array_to_string_comma_default" />

#### `concat(value, ...)`

Concatenates multiple strings or lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>.

<SqlLogicTest id="sql/functions/list/concat_1" />

<SqlLogicTest id="sql/functions/list/concat_2" />

#### `contains(list, element)`

Returns `true` if the `list` contains the `element`.

<SqlLogicTest id="sql/functions/list/contains" />

#### `flatten(nested_list)`

[Flattens](#flattening) a nested list by one level.

<SqlLogicTest id="sql/functions/list/flatten" />

#### `generate_series(start[, stop][, step])` {#generate_seriesstart-stop-step}

Returns a row for each value from `start` to `stop`, with `stop` included. [`range`](#rangestart-stop-step) returns the values as a list.

<SqlLogicTest id="sql/functions/list/generate_series" />

#### `length(list)`

Returns the length of the `list`. Aliases: `char_length`, `character_length`, `len`.

<SqlLogicTest id="sql/functions/list/length" />

#### `list_aggregate(list, function_name, ...)`

Executes the aggregate function `function_name` on the elements of `list`. See the [List Aggregates](#list-aggregates) section for more details. Aliases: `aggregate`, `array_aggr`, `array_aggregate`, `list_aggr`.

<SqlLogicTest id="sql/functions/list/list_aggregate" />

#### `list_any_value(list)`

Applies aggregate function [`any_value`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_any_value" />

#### `list_append(list, element)`

Appends `element` to `list`. Aliases: `array_append`, `array_push_back`.

<SqlLogicTest id="sql/functions/list/list_append" />

#### `list_approx_count_distinct(list)`

Applies aggregate function [`approx_count_distinct`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_approx_count_distinct" />

#### `list_avg(list)`

Applies aggregate function [`avg`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_avg" />

#### `list_bit_and(list)`

Applies aggregate function [`bit_and`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_bit_and" />

#### `list_bit_or(list)`

Applies aggregate function [`bit_or`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_bit_or" />

#### `list_bit_xor(list)`

Applies aggregate function [`bit_xor`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_bit_xor" />

#### `list_bool_and(list)`

Applies aggregate function [`bool_and`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_bool_and" />

#### `list_bool_or(list)`

Applies aggregate function [`bool_or`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_bool_or" />

#### `list_concat(list_1, ..., list_n)`

Concatenates lists. `NULL` inputs are skipped. See also <a href="#arg1--arg2">operator <code>&#124;&#124;</code></a>. Aliases: `list_cat`, `array_concat`, `array_cat`.

<SqlLogicTest id="sql/functions/list/list_concat" />

#### `list_contains(list, element)`

Returns true if the list contains the element. Aliases: `array_contains`, `array_has`, `list_has`.

<SqlLogicTest id="sql/functions/list/list_contains" />

#### `list_cosine_distance(list1, list2)`

Computes the cosine distance between two same-sized lists. Alias: `<=>`.

<SqlLogicTest id="sql/functions/list/list_cosine_distance" />

#### `list_cosine_similarity(list1, list2)`

Computes the cosine similarity between two same-sized lists.

<SqlLogicTest id="sql/functions/list/list_cosine_similarity" />

#### `list_count(list)`

Applies aggregate function [`count`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_count" />

#### `list_distance(list1, list2)`

Calculates the Euclidean distance between two points with coordinates given in two inputs lists of equal length. Alias: `<->`.

<SqlLogicTest id="sql/functions/list/list_distance" />

#### `list_distinct(list)`

Removes all duplicates and `NULL` values from a list. Does not preserve the original order. Alias: `array_distinct`.

<SqlLogicTest id="sql/functions/list/list_distinct" />

#### `list_entropy(list)`

Applies aggregate function [`entropy`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_entropy" />

#### `list_extract(list, index)`

Extract the `index`th (1-based) value from the list. Alias: `list_element`.

<SqlLogicTest id="sql/functions/list/list_extract" />

#### `list_filter(list, lambda(x))`

Constructs a list from those elements of the input `list` for which the `lambda` function returns `true`. SereneDB must be able to cast the `lambda` function's return type to `BOOL`. The return type of `list_filter` is the same as the input list's. See [`list_filter` examples](../../sql/functions/lambda.md#list_filter-examples). Aliases: `array_filter`, `filter`.

<SqlLogicTest id="sql/functions/list/list_filter" />

#### `list_first(list)`

Applies aggregate function [`first`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_first" />

#### `list_grade_up(list[, col1][, col2])`

Works like [`list_sort`](#list_sortlist-col1-col2), but the results are the indexes that correspond to the position in the original list instead of the actual values. Aliases: `array_grade_up`, `grade_up`.

<SqlLogicTest id="sql/functions/list/list_grade_up" />

#### `list_has_all(list1, list2)`

Returns true if all elements of list2 are in list1. NULLs are ignored. Aliases: `<@`, `@>`, `array_has_all`.

<SqlLogicTest id="sql/functions/list/list_has_all" />

#### `list_has_any(list1, list2)`

Returns true if the lists have any element in common. NULLs are ignored. Aliases: `&&`, `array_has_any`.

<SqlLogicTest id="sql/functions/list/list_has_any" />

#### `list_histogram(list)`

Applies aggregate function [`histogram`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_histogram" />

#### `list_inner_product(list1, list2)`

Computes the inner product between two same-sized lists. Alias: `list_dot_product`.

<SqlLogicTest id="sql/functions/list/list_inner_product" />

#### `list_intersect(list1, list2)`

Returns a list of all the elements that exist in both `list1` and `list2`, without duplicates. Alias: `array_intersect`.

<SqlLogicTest id="sql/functions/list/list_intersect" />

#### `list_kurtosis(list)`

Applies aggregate function [`kurtosis`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_kurtosis" />

#### `list_kurtosis_pop(list)`

Applies aggregate function [`kurtosis_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_kurtosis_pop" />

#### `list_last(list)`

Applies aggregate function [`last`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_last" />

#### `list_mad(list)`

Applies aggregate function [`mad`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_mad" />

#### `list_max(list)`

Applies aggregate function [`max`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_max" />

#### `list_median(list)`

Applies aggregate function [`median`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_median" />

#### `list_min(list)`

Applies aggregate function [`min`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_min" />

#### `list_mode(list)`

Applies aggregate function [`mode`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_mode" />

#### `list_negative_inner_product(list1, list2)`

Computes the negative inner product between two same-sized lists. Alias: `list_negative_dot_product`.

<SqlLogicTest id="sql/functions/list/list_negative_inner_product" />

#### `list_position(list, element)`

Returns the index of the `element` if the `list` contains the `element`. If the `element` is not found, it returns `NULL`. Aliases: `array_indexof`, `array_position`, `list_indexof`.

<SqlLogicTest id="sql/functions/list/list_position" />

#### `list_prepend(element, list)`

Prepends `element` to `list`. Alias: `array_prepend`.

<SqlLogicTest id="sql/functions/list/list_prepend" />

#### `list_product(list)`

Applies aggregate function [`product`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_product" />

#### `list_reduce(list, lambda(x,y)[, initial_value])`

Reduces all elements of the input `list` into a single scalar value by executing the `lambda` function on a running result and the next list element. The `lambda` function has an optional `initial_value` argument. See [`list_reduce` examples](../../sql/functions/lambda.md#list_reduce-examples). Aliases: `array_reduce`, `reduce`.

<SqlLogicTest id="sql/functions/list/list_reduce" />

#### `list_resize(list, size[[, value]])`

Resizes the `list` to contain `size` elements. Initializes new elements with `value` or `NULL` if `value` is not set. Alias: `array_resize`.

<SqlLogicTest id="sql/functions/list/list_resize" />

#### `list_reverse(list)`

Reverses the `list`. Alias: `array_reverse`.

<SqlLogicTest id="sql/functions/list/list_reverse" />

#### `list_reverse_sort(list[, col1])`

Sorts the elements of the list in reverse order. See the [Sorting Lists](#sorting-lists) section for more details about sorting order and `NULL` values. Alias: `array_reverse_sort`.

<SqlLogicTest id="sql/functions/list/list_reverse_sort" />

#### `list_select(value_list, index_list)`

Returns a list based on the elements selected by the `index_list`. Alias: `array_select`.

<SqlLogicTest id="sql/functions/list/list_select" />

#### `list_sem(list)`

Applies aggregate function [`sem`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_sem" />

#### `list_skewness(list)`

Applies aggregate function [`skewness`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_skewness" />

#### `list_slice(list, begin, end)`

Extracts a sublist or substring using [slice conventions](../../sql/functions/list.md#slicing). Negative values are accepted. Alias: `array_slice`.

<SqlLogicTest id="sql/functions/list/list_slice_3" />

#### `list_slice(list, begin, end, step)`

list_slice with added step feature. Alias: `array_slice`.

<SqlLogicTest id="sql/functions/list/list_slice_4" />

#### `list_sort(list[, col1][, col2])`

Sorts the elements of the list. See the [Sorting Lists](#sorting-lists) section for more details about sorting order and `NULL` values. Alias: `array_sort`.

<SqlLogicTest id="sql/functions/list/list_sort" />

#### `list_stddev_pop(list)`

Applies aggregate function [`stddev_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_stddev_pop" />

#### `list_stddev_samp(list)`

Applies aggregate function [`stddev_samp`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_stddev_samp" />

#### `list_string_agg(list)`

Applies aggregate function [`string_agg`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_string_agg" />

#### `list_sum(list)`

Applies aggregate function [`sum`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_sum" />

#### `list_transform(list, lambda(x))`

Returns a list that is the result of applying the `lambda` function to each element of the input `list`. The return type is defined by the return type of the `lambda` function. See [`list_transform` examples](../../sql/functions/lambda.md#list_transform-examples). Aliases: `apply`, `array_apply`, `array_transform`, `list_apply`.

<SqlLogicTest id="sql/functions/list/list_transform" />

#### `list_unique(list)`

Counts the unique elements of a `list`. Alias: `array_unique`.

<SqlLogicTest id="sql/functions/list/list_unique" />

#### `list_value(arg, ...)`

Creates a LIST containing the argument values. Alias: `list_pack`.

<SqlLogicTest id="sql/functions/list/list_value" />

#### `list_var_pop(list)`

Applies aggregate function [`var_pop`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_var_pop" />

#### `list_var_samp(list)`

Applies aggregate function [`var_samp`](../../reference/sql/functions/aggregates.md#general-aggregate-functions) to the `list`.

<SqlLogicTest id="sql/functions/list/list_var_samp" />

#### `list_where(value_list, mask_list)`

Returns a list with the `BOOLEAN`s in `mask_list` applied as a mask to the `value_list`. Alias: `array_where`.

<SqlLogicTest id="sql/functions/list/list_where" />

#### `list_zip(list_1, ..., list_n[, truncate])`

Zips n `LIST`s to a new `LIST` whose length will be that of the longest list. Its elements are structs of n elements from each list `list_1`, …, `list_n`, missing elements are replaced with `NULL`. If `truncate` is set, all lists are truncated to the smallest list length. Alias: `array_zip`.

<SqlLogicTest id="sql/functions/list/list_zip_1" />

<SqlLogicTest id="sql/functions/list/list_zip_2" />

<SqlLogicTest id="sql/functions/list/list_zip_3" />

#### `range(start[, stop][, step])` {#rangestart-stop-step}

Creates a list of values between `start` and `stop` - the stop parameter is exclusive.

<SqlLogicTest id="sql/functions/list/range" />

#### `repeat(list, count)`

Repeats the `list` `count` number of times.

<SqlLogicTest id="sql/functions/list/repeat" />

#### `unnest(list)`

Unnests a list by one level. Note that this is a special function that alters the cardinality of the result. See the [unnest page](../../reference/sql/select/unnest.md) for more details.

<SqlLogicTest id="sql/functions/list/unnest" />

#### `unpivot_list(arg, ...)`

Identical to list_value, but generated as part of unpivot for better error messages.

<SqlLogicTest id="sql/functions/list/unpivot_list" />

## List Operators

The following operators are supported for lists:

<!-- markdownlint-disable MD056 -->

| Operator                  | Description                                                                                                           | Example                                       | Result               |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------- | --------------------------------------------- | -------------------- |
| `&&`                      | Alias for [`list_has_any`](#list_has_anylist1-list2).                                                                 | `[1, 2, 3, 4, 5] && [2, 5, 5, 6]`             | `true`               |
| `@>`                      | Alias for [`list_has_all`](#list_has_alllist1-list2), where the list on the **right** of the operator is the sublist. | `[1, 2, 3, 4] @> [3, 4, 3]`                   | `true`               |
| `<@`                      | Alias for [`list_has_all`](#list_has_alllist1-list2), where the list on the **left** of the operator is the sublist.  | `[1, 4] <@ [1, 2, 3, 4]`                      | `true`               |
| <code>&#124;&#124;</code> | Same as [`list_concat`](#list_concatlist_1--list_n): a `NULL` list counts as an empty list.                    | <code>[1, 2, 3] &#124;&#124; [4, 5, 6]</code> | `[1, 2, 3, 4, 5, 6]` |
| `<=>`                     | Alias for [`list_cosine_distance`](#list_cosine_distancelist1-list2).                                                 | `[1, 2, 3] <=> [1, 2, 5]`                     | `0.007416606`        |
| `<->`                     | Alias for [`list_distance`](#list_distancelist1-list2).                                                               | `[1, 2, 3] <-> [1, 2, 5]`                     | `2.0`                |

<!-- markdownlint-enable MD056 -->

## List Comprehension

Python-style list comprehension can be used to compute expressions over elements in a list. For example:

<SqlLogicTest id="sql/functions/list/example_001" />

<SqlLogicTest id="sql/functions/list/example_002" />

List comprehensions can also use the position of the list elements by adding a second variable.
In the following example, we use `x, i`, where `x` is the value and `i` is the position:

<SqlLogicTest id="sql/functions/list/example_003" />

Under the hood, `[f(x) FOR x IN l IF g(x)]` is translated to:

<SqlLogicTest id="sql/functions/list/example_004" />

## Range Functions

SereneDB offers two range functions, [`range(start, stop, step)`](#range) and [`generate_series(start, stop, step)`](#generate_series), and their variants with default arguments for `start` and `step`. `range` returns a list and leaves out `stop`. `generate_series` returns a row for each value and includes `stop`.

### `range`

The `range` function creates a list of values in the range between `start` and `stop`. The list includes `start` and leaves out `stop`. The default value of `start` is 0 and the default value of `step` is 1.

Based on the number of arguments, the following variants of `range` exist.

#### `range(stop)`

<SqlLogicTest id="sql/functions/list/example_005" />

#### `range(start, stop)`

<SqlLogicTest id="sql/functions/list/example_006" />

#### `range(start, stop, step)` {#range-with-step}

<SqlLogicTest id="sql/functions/list/example_007" />

### `generate_series`

The `generate_series` function returns a row for each value from `start` to `stop`. Both are included. The default value of `start` is 0 and the default value of `step` is 1.

Most functions that take a list, such as `len` and `list_sum`, fail when their argument is `generate_series`. Use `range` there, or collect the rows into a list with `ARRAY(SELECT generate_series(2, 5))`. `list_transform`, `list_filter` and list comprehensions accept `generate_series`.

Based on the number of arguments, the following variants of `generate_series` exist.

#### `generate_series(stop)`

<SqlLogicTest id="sql/functions/list/example_008" />

#### `generate_series(start, stop)`

<SqlLogicTest id="sql/functions/list/example_009" />

#### `generate_series(start, stop, step)` {#generate_series-with-step}

<SqlLogicTest id="sql/functions/list/example_010" />

#### `generate_subscripts(arr, dim)`

The `generate_subscripts(arr, dim)` function generates indexes along the `dim`th dimension of array `arr`.

<SqlLogicTest id="sql/functions/list/example_011" />

### Date Ranges

Date ranges are also supported for `TIMESTAMP` and `TIMESTAMP WITH TIME ZONE` values.
Note that for these types, the `stop` and `step` arguments have to be specified explicitly (a default value is not provided).

#### `range` for Date Ranges

<SqlLogicTest id="sql/functions/list/example_012" />

#### `generate_series` for Date Ranges

<SqlLogicTest id="sql/functions/list/example_013" />

## Slicing

The function [`list_slice`](#list_slicelist-begin-end) can be used to extract a sublist from a list. The following variants exist:

-   `list_slice(list, begin, end)`
-   `list_slice(list, begin, end, step)`
-   `array_slice(list, begin, end)`
-   `array_slice(list, begin, end, step)`
-   `list[begin:end]`
-   `list[begin:end:step]`

The arguments are as follows:

-   `list`
    -   Is the list to be sliced
-   `begin`
    -   Is the index of the first element to be included in the slice
    -   When `begin < 0` the index is counted from the end of the list
    -   When `begin < 0` and `-begin > length`, `begin` is clamped to the beginning of the list
    -   When `begin > length`, the result is an empty list
    -   **Bracket Notation:** When `begin` is omitted, it defaults to the beginning of the list
-   `end`
    -   Is the index of the last element to be included in the slice
    -   When `end < 0` the index is counted from the end of the list
    -   When `end > length`, end is clamped to `length`
    -   When `end < begin`, the result is an empty list
    -   **Bracket Notation:** When `end` is omitted, it defaults to the end of the list. When `end` is omitted and a `step` is provided, `end` must be replaced with a `-`
-   `step` _(optional)_
    -   Is the step size between elements in the slice
    -   When `step < 0` the slice is reversed, and `begin` and `end` are swapped
    -   Must be non-zero

Examples:

<SqlLogicTest id="sql/functions/list/example_014" />

<SqlLogicTest id="sql/functions/list/example_015" />

<SqlLogicTest id="sql/functions/list/example_016" />

<SqlLogicTest id="sql/functions/list/example_017" />

<SqlLogicTest id="sql/functions/list/example_018" />

<SqlLogicTest id="sql/functions/list/example_019" />

## List Aggregates

The function [`list_aggregate`](#list_aggregatelist-function_name-) allows the execution of arbitrary existing aggregate functions on the elements of a list. Its first argument is the list (column), its second argument is the aggregate function name, e.g., `min`, `histogram` or `sum`.

`list_aggregate` accepts additional arguments after the aggregate function name. These extra arguments are passed directly to the aggregate function, which serves as the second argument of `list_aggregate`.

Order-sensitive aggregate functions are applied in the order of the list. The `ORDER BY`, `DISTINCT` and `FILTER` clauses are not supported by `list_aggregate`.
They may instead be emulated using `list_sort`, `list_grade_up`, `list_select`, `list_distinct` and `list_filter`.

<SqlLogicTest id="sql/functions/list/example_020" />

<SqlLogicTest id="sql/functions/list/example_021" />

<SqlLogicTest id="sql/functions/list/example_022" />

<SqlLogicTest id="sql/functions/list/example_023" />

### `list_*` Rewrite Functions

The following is a list of existing rewrites. Rewrites simplify the use of the list aggregate function by only taking the list (column) as their argument. `list_avg`, `list_var_samp`, `list_var_pop`, `list_stddev_pop`, `list_stddev_samp`, `list_sem`, `list_approx_count_distinct`, `list_bit_xor`, `list_bit_or`, `list_bit_and`, `list_bool_and`, `list_bool_or`, `list_count`, `list_entropy`, `list_last`, `list_first`, `list_kurtosis`, `list_kurtosis_pop`, `list_min`, `list_max`, `list_product`, `list_skewness`, `list_sum`, `list_string_agg`, `list_mode`, `list_median`, `list_mad` and `list_histogram`.

<SqlLogicTest id="sql/functions/list/example_024" />

<SqlLogicTest id="sql/functions/list/example_025" />

<SqlLogicTest id="sql/functions/list/example_026" />

#### `array_to_string`

Concatenates list/array elements using an optional delimiter.

<SqlLogicTest id="sql/functions/list/example_027" />

For a list that is not nested and has an element that is not `NULL`, the following SQL gives the same result:

<SqlLogicTest id="sql/functions/list/example_028" />

## Sorting Lists

The function `list_sort` sorts the elements of a list either in ascending or descending order.
In addition, it allows specifying whether `NULL` values should be moved to the beginning or to the end of the list.
It has the same sorting behavior as SereneDB's `ORDER BY` clause.
Therefore, (nested) values compare the same in `list_sort` as in `ORDER BY`.

By default, if no modifiers are provided, SereneDB sorts `ASC NULLS LAST`.
I.e., the values are sorted in ascending order and `NULL` values are placed last.
This is identical to the default sort order of SQLite.
The default sort order can be changed using [`PRAGMA` statements.](../query_syntax/orderby).

`list_sort` leaves it open to the user whether they want to use the default sort order or a custom order.
`list_sort` takes up to two additional optional parameters.
The second parameter provides the sort order and can be either `ASC` or `DESC`.
The third parameter provides the `NULL` order and can be either `NULLS FIRST` or `NULLS LAST`.

This query uses the default sort order and the default `NULL` order.

<SqlLogicTest id="sql/functions/list/example_029" />

<SqlLogicTest id="sql/functions/list/example_030" />

This query provides the sort order.
The `NULL` order uses the configurable default value.

<SqlLogicTest id="sql/functions/list/example_031" />

<SqlLogicTest id="sql/functions/list/example_032" />

This query provides both the sort order and the `NULL` order.

<SqlLogicTest id="sql/functions/list/example_033" />

<SqlLogicTest id="sql/functions/list/example_034" />

`list_reverse_sort` has an optional second parameter providing the `NULL` sort order.
It can be either `NULLS FIRST` or `NULLS LAST`.

This query uses the default `NULL` sort order.

<SqlLogicTest id="sql/functions/list/example_035" />

<SqlLogicTest id="sql/functions/list/example_036" />

This query provides the `NULL` sort order.

<SqlLogicTest id="sql/functions/list/example_037" />

<SqlLogicTest id="sql/functions/list/example_038" />

## Flattening

The flatten function is a scalar function that converts a list of lists into a single list by concatenating each sub-list together.
Note that this only flattens one level at a time, not all levels of sub-lists.

Convert a list of lists into a single list:

<SqlLogicTest id="sql/functions/list/example_039" />

If the list has multiple levels of lists, only the first level of sub-lists is concatenated into a single list:

<SqlLogicTest id="sql/functions/list/example_040" />

In general, the input to the flatten function should be a list of lists (not a single level list).
However, the flatten function has specific behavior when handling empty lists and `NULL` values.

If the input list is empty, return an empty list:

<SqlLogicTest id="sql/functions/list/example_041" />

If the entire input to flatten is `NULL`, return `NULL`:

<SqlLogicTest id="sql/functions/list/example_042" />

If a list whose only entry is `NULL` is flattened, return an empty list:

<SqlLogicTest id="sql/functions/list/example_043" />

If the sub-list in a list of lists only contains `NULL`, do not modify the sub-list:

<SqlLogicTest id="sql/functions/list/example_044" />

Even if the only contents of each sub-list is `NULL`, still concatenate them together. Note that no de-duplication occurs when flattening. See `list_distinct` function for de-duplication:

<SqlLogicTest id="sql/functions/list/example_045" />

## Lambda Functions

SereneDB supports lambda functions in the form `lambda parameter1, parameter2, ...:  expression`.
For details, see the [lambda functions page](../../sql/functions/lambda.md).

## Related Functions

-   The [aggregate functions](../../reference/sql/functions/aggregates.md) `list` and `histogram` produce lists and lists of structs.
-   The [`unnest` function](../../reference/sql/select/unnest.md) is used to unnest a list by one level.
