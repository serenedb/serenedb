////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include <string_view>

#include "iresearch/function/built_in_functions.hpp"

namespace duckdb {
namespace {

struct Macro {
  std::string_view name;
  std::string_view definition;
};

constexpr Macro kMacros[] = {
  {"current_catalog", "() AS current_database()"},
  {"user", "() AS current_user"},
  {"pg_sleep", "(seconds) AS sleep_ms(CAST(seconds * 1000 AS BIGINT))"},
  {"if", "(a, b, c) AS CASE WHEN a THEN b ELSE c END"},
  {"assert_true",
   "(condition) AS CASE WHEN condition THEN NULL "
   "ELSE error('Assertion failed') END, "
   "(condition, message) AS CASE WHEN condition THEN NULL ELSE "
   "error(COALESCE('Assertion: ' || message, 'Assertion failed')) END"},

  {"list_append", "(l, e) AS list_concat(l, list_value(e))"},
  {"array_append", "(arr, el) AS list_append(arr, el)"},
  {"list_prepend", "(e, l) AS list_concat(list_value(e), l)"},
  {"array_prepend", "(el, arr) AS list_prepend(el, arr)"},
  {"array_pop_back", "(arr) AS arr[:LEN(arr)-1]"},
  {"array_pop_front", "(arr) AS arr[2:]"},
  {"array_push_back", "(arr, e) AS list_concat(arr, list_value(e))"},
  {"array_push_front", "(arr, e) AS list_concat(list_value(e), arr)"},
  {"array_to_string",
   "(arr, sep) AS case len(arr::varchar[]) when 0 then '' "
   "else list_aggr(arr::varchar[], 'string_agg', sep) end, "
   "(arr, sep, null_string) AS case when arr is null or sep is null then null "
   "else coalesce(list_aggr(list_transform(arr::varchar[], "
   "lambda x: coalesce(x, null_string)), 'string_agg', sep), '') end"},
  {"array_to_string_comma_default",
   "(arr, sep := ',') AS case len(arr::varchar[]) when 0 then '' "
   "else list_aggr(arr::varchar[], 'string_agg', sep) end"},
  {"generate_subscripts",
   "(arr, dim := 1, reverse := false) AS unnest(CASE WHEN reverse "
   "THEN generate_series(array_length(arr, dim), 1, -1) "
   "ELSE generate_series(1, array_length(arr, dim)) END)"},
  {"list_reverse", "(l) AS l[:-:-1]"},
  {"array_reverse", "(l) AS list_reverse(l)"},

  {"fdiv", "(x, y) AS floor(x/y)"},
  {"fmod", "(x, y) AS (x-y*floor(x/y))"},
  {"geomean", "(x) AS exp(avg(ln(x)))"},
  {"geometric_mean", "(x) AS geomean(x)"},
  {"weighted_avg",
   "(value, weight) AS SUM(value * weight) / "
   "SUM(CASE WHEN value IS NOT NULL THEN weight ELSE 0 END)"},
  {"wavg", "(value, weight) AS weighted_avg(value, weight)"},
  {"variant_group_array", "(x) AS list(x)::VARIANT"},

  {"list_avg", "(l) AS list_aggr(l, 'avg')"},
  {"list_var_samp", "(l) AS list_aggr(l, 'var_samp')"},
  {"list_var_pop", "(l) AS list_aggr(l, 'var_pop')"},
  {"list_stddev_pop", "(l) AS list_aggr(l, 'stddev_pop')"},
  {"list_stddev_samp", "(l) AS list_aggr(l, 'stddev_samp')"},
  {"list_sem", "(l) AS list_aggr(l, 'sem')"},
  {"list_approx_count_distinct",
   "(l) AS list_aggr(l, 'approx_count_distinct')"},
  {"list_bit_xor", "(l) AS list_aggr(l, 'bit_xor')"},
  {"list_bit_or", "(l) AS list_aggr(l, 'bit_or')"},
  {"list_bit_and", "(l) AS list_aggr(l, 'bit_and')"},
  {"list_bool_and", "(l) AS list_aggr(l, 'bool_and')"},
  {"list_bool_or", "(l) AS list_aggr(l, 'bool_or')"},
  {"list_count", "(l) AS list_aggr(l, 'count')"},
  {"list_entropy", "(l) AS list_aggr(l, 'entropy')"},
  {"list_last", "(l) AS list_aggr(l, 'last')"},
  {"list_first", "(l) AS list_aggr(l, 'first')"},
  {"list_any_value", "(l) AS list_aggr(l, 'any_value')"},
  {"list_kurtosis", "(l) AS list_aggr(l, 'kurtosis')"},
  {"list_kurtosis_pop", "(l) AS list_aggr(l, 'kurtosis_pop')"},
  {"list_min", "(l) AS list_aggr(l, 'min')"},
  {"list_max", "(l) AS list_aggr(l, 'max')"},
  {"list_product", "(l) AS list_aggr(l, 'product')"},
  {"list_skewness", "(l) AS list_aggr(l, 'skewness')"},
  {"list_sum", "(l) AS list_aggr(l, 'sum')"},
  {"list_string_agg", "(l) AS list_aggr(l, 'string_agg')"},
  {"list_mode", "(l) AS list_aggr(l, 'mode')"},
  {"list_median", "(l) AS list_aggr(l, 'median')"},
  {"list_mad", "(l) AS list_aggr(l, 'mad')"},
  {"list_histogram", "(l) AS list_aggr(l, 'histogram')"},

  {"map_contains_entry",
   "(map, key, value) AS contains(map_entries(map), "
   "{'key': key, 'value': value})"},
  {"map_contains_value", "(map, value) AS contains(map_values(map), value)"},

  {"date_add", "(date, \"interval\") AS date + interval"},
  {"days_in_month", "(date) AS day(last_day(date))"},
  {"ago", "(i) AS current_timestamp - i::interval"},

  {"regexp_split_to_table",
   "(text, pattern) AS unnest(string_split_regex(text, pattern))"},
  {"md5_number_upper",
   "(param) AS ((md5_number(param)::bit::varchar)[65:])::bit::uint64"},
  {"md5_number_lower",
   "(param) AS ((md5_number(param)::bit::varchar)[:64])::bit::uint64"},

  {"get_block_size",
   "(db_name) AS (SELECT block_size FROM pragma_database_size() "
   "WHERE database_name = db_name)"},

  {"histogram_values",
   R"((source, col_name, bin_count := 10, technique := 'auto') AS TABLE
WITH bins AS (
  SELECT
    CASE
    WHEN (NOT (can_cast_implicitly(MIN(col_name), NULL::BIGINT) OR
               can_cast_implicitly(MIN(col_name), NULL::DOUBLE) OR
               can_cast_implicitly(MIN(col_name), NULL::TIMESTAMP))
          AND technique = 'auto') OR technique = 'sample'
    THEN approx_top_k(col_name, bin_count)
    WHEN technique = 'equi-height'
    THEN quantile(col_name,
                  [x / bin_count::DOUBLE for x in generate_series(1, bin_count)])
    WHEN technique = 'equi-width'
    THEN equi_width_bins(MIN(col_name), MAX(col_name), bin_count, false)
    WHEN technique = 'equi-width-nice' OR technique = 'auto'
    THEN equi_width_bins(MIN(col_name), MAX(col_name), bin_count, true)
    ELSE error(concat('Unrecognized technique ', technique))
    END AS bins
  FROM query_table(source::VARCHAR)
)
SELECT UNNEST(map_keys(histogram)) AS bin,
       UNNEST(map_values(histogram)) AS count
FROM (
  SELECT CASE
    WHEN (NOT (can_cast_implicitly(MIN(col_name), NULL::BIGINT) OR
               can_cast_implicitly(MIN(col_name), NULL::DOUBLE) OR
               can_cast_implicitly(MIN(col_name), NULL::TIMESTAMP))
          AND technique = 'auto') OR technique = 'sample'
    THEN histogram_exact(col_name, bins)
    ELSE histogram(col_name, bins)
    END AS histogram
  FROM query_table(source::VARCHAR), bins
))"},
  {"histogram",
   R"((source, col_name, bin_count := 10, technique := 'auto') AS TABLE
SELECT
  CASE
  WHEN is_histogram_other_bin(bin)
  THEN '(other values)'
  WHEN (NOT (can_cast_implicitly(bin, NULL::BIGINT) OR
             can_cast_implicitly(bin, NULL::DOUBLE) OR
             can_cast_implicitly(bin, NULL::TIMESTAMP))
        AND technique = 'auto') OR technique = 'sample'
  THEN bin::VARCHAR
  WHEN row_number() over () = 1
  THEN concat('x <= ', bin::VARCHAR)
  ELSE concat(lag(bin::VARCHAR) over (), ' < x <= ', bin::VARCHAR)
  END AS bin,
  count,
  bar(count, 0, max(count) over ()) AS bar
FROM histogram_values(source, col_name, bin_count := bin_count,
                      technique := technique))"},
  {"sdb_logs_parsed",
   "(log_type) AS TABLE SELECT * EXCLUDE (message), "
   "UNNEST(parse_sdb_log_message(log_type, message)) "
   "FROM sdb_logs(denormalized_table = 1) WHERE type ILIKE log_type"},
  {"sdb_profiling_settings",
   "() AS TABLE "
   "SELECT * EXCLUDE (input_type, scope, aliases, typed_value) "
   "FROM sdb_settings(deprecated := false) "
   "WHERE name IN ('enable_profiling', 'profiling_coverage', "
   "'profiling_output', 'profiling_mode', 'tracked_metrics')"},
};

}  // namespace

void RegisterDefaultMacros(BuiltinFunctions& builtins) {
  for (const auto& macro : kMacros) {
    builtins.AddMacro(macro.name, macro.definition);
  }
}

}  // namespace duckdb
