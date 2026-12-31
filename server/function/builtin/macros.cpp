////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include <absl/strings/str_cat.h>

#include <string_view>

#include "server/function/builtin/loader.hpp"

namespace duckdb {
namespace {

constexpr BuiltinMacro kMacros[] = {
  {"current_catalog", {}, "current_database()"},
  {"user", {}, "current_user"},
  {"pg_sleep",
   {{"seconds"}},
   "sleep_ms(CAST(ceil(CAST(seconds AS DOUBLE) * 1000) AS BIGINT))"},
  {"if", {{"a"}, {"b"}, {"c"}}, "CASE WHEN a THEN b ELSE c END"},
  {"assert_true",
   {{"condition"}},
   "CASE WHEN condition THEN NULL ELSE error('Assertion failed') END"},
  {"assert_true",
   {{"condition"}, {"message"}},
   "CASE WHEN condition THEN NULL ELSE "
   "error(COALESCE('Assertion: ' || message, 'Assertion failed')) END"},

  {"list_append", {{"l"}, {"e"}}, "list_concat(l, list_value(e))"},
  {"array_append", {{"arr"}, {"el"}}, "list_append(arr, el)"},
  {"list_prepend", {{"e"}, {"l"}}, "list_concat(list_value(e), l)"},
  {"array_prepend", {{"el"}, {"arr"}}, "list_prepend(el, arr)"},
  {"array_pop_back", {{"arr"}}, "arr[:LEN(arr)-1]"},
  {"array_pop_front", {{"arr"}}, "arr[2:]"},
  {"array_push_back", {{"arr"}, {"e"}}, "list_concat(arr, list_value(e))"},
  {"array_push_front", {{"arr"}, {"e"}}, "list_concat(list_value(e), arr)"},
  {"array_to_string_comma_default",
   {{"arr"}, {.name = "sep", .default_value = "','"}},
   "case len(arr::varchar[]) when 0 then '' "
   "else list_aggr(arr::varchar[], 'string_agg', sep) end"},
  {"generate_subscripts",
   {{"arr"},
    {.name = "dim", .default_value = "1"},
    {.name = "reverse", .default_value = "false"}},
   "unnest(CASE WHEN reverse "
   "THEN generate_series(array_upper(arr, dim), array_lower(arr, dim), -1) "
   "ELSE generate_series(array_lower(arr, dim), array_upper(arr, dim)) END)"},
  {"list_reverse", {{"l"}}, "l[:-:-1]"},
  {"array_reverse", {{"l"}}, "list_reverse(l)"},

  {"fdiv", {{"x"}, {"y"}}, "floor(x/y)"},
  {"geomean", {{"x"}}, "exp(avg(ln(x)))"},
  {"geometric_mean", {{"x"}}, "geomean(x)"},
  {"weighted_avg",
   {{"value"}, {"weight"}},
   "SUM(value * weight) / "
   "SUM(CASE WHEN value IS NOT NULL THEN weight ELSE 0 END)"},
  {"wavg", {{"value"}, {"weight"}}, "weighted_avg(value, weight)"},
  {"variant_group_array", {{"x"}}, "list(x)::VARIANT"},

  {"map_contains_entry",
   {{"map"}, {"key"}, {"value"}},
   "contains(map_entries(map), {'key': key, 'value': value})"},
  {"map_contains_value",
   {{"map"}, {"value"}},
   "contains(map_values(map), value)"},

  {"~<~", {{"a"}, {"b"}}, "a COLLATE \"C\" < b COLLATE \"C\""},
  {"~<=~", {{"a"}, {"b"}}, "a COLLATE \"C\" <= b COLLATE \"C\""},
  {"~>=~", {{"a"}, {"b"}}, "a COLLATE \"C\" >= b COLLATE \"C\""},
  {"~>~", {{"a"}, {"b"}}, "a COLLATE \"C\" > b COLLATE \"C\""},

  {"current_timestamp",
   {{"precision"}},
   "make_timestamptz("
   "round(epoch_us(now()), least(precision, 6) - 6)::BIGINT)"},
  {"localtimestamp",
   {{"precision"}},
   "make_timestamp("
   "round(epoch_us(localtimestamp), least(precision, 6) - 6)::BIGINT)"},
  {"current_time", {{"precision"}}, "current_timestamp(precision)::TIMETZ"},
  {"localtime", {{"precision"}}, "localtimestamp(precision)::TIME"},
  {"date_add", {{"date"}, {"interval"}}, "date + interval"},
  {"date_add",
   {{"date"}, {"interval"}, {"zone"}},
   "date_subtract(date, -interval, zone)"},
  {"days_in_month", {{"date"}}, "day(last_day(date))"},
  {"ago", {{"i"}}, "current_timestamp - i::interval"},

  {"regexp_split_to_table",
   {{"text"}, {"pattern"}},
   "unnest(string_split_regex(text, pattern))"},
  {"regexp_split_to_table",
   {{"text"}, {"pattern"}, {"flags"}},
   "unnest(string_split_regex(text, pattern, flags))"},
  {.name = "st_dump",
   .parameters = {{"geom"}},
   .expression = "unnest(sdb_dump(geom))",
   .returns_record = true},
  {.name = "st_dumppoints",
   .parameters = {{"geom"}},
   .expression = "unnest(sdb_dump_points(geom))",
   .returns_record = true},
  {.name = "st_dumpsegments",
   .parameters = {{"geom"}},
   .expression = "unnest(sdb_dump_segments(geom))",
   .returns_record = true},
  {.name = "st_dumprings",
   .parameters = {{"geom"}},
   .expression = "unnest(sdb_dump_rings(geom))",
   .returns_record = true},
  {"st_bdpolyfromtext",
   {{"wkt"}, {"srid"}},
   "CASE WHEN geometrytype(st_geomfromtext(wkt)) <> 'MULTILINESTRING' "
   "THEN error('ST_BdPolyFromText takes a MULTILINESTRING') "
   "WHEN geometrytype(st_buildarea(st_geomfromtext(wkt))) = 'MULTIPOLYGON' "
   "THEN error('ST_BdPolyFromText found more than one polygon, "
   "which ST_BdMPolyFromText returns') "
   "ELSE st_buildarea(st_geomfromtext(wkt, srid)) END"},
  {"st_bdmpolyfromtext",
   {{"wkt"}, {"srid"}},
   "CASE WHEN geometrytype(st_geomfromtext(wkt)) <> 'MULTILINESTRING' "
   "THEN error('ST_BdMPolyFromText takes a MULTILINESTRING') "
   "ELSE st_multi(st_buildarea(st_geomfromtext(wkt, srid))) END"},
  {"postgis_lib_version", {}, "'3.6.4'"},
  {"postgis_scripts_installed", {}, "postgis_lib_version()"},
  {"postgis_scripts_released", {}, "postgis_lib_version()"},
  {"postgis_version", {}, "'3.6 USE_GEOS=1 USE_PROJ=1 USE_STATS=1'"},
  {"postgis_geos_version", {}, "'3.14.0-CAPI-1.20.0'"},
  {"postgis_proj_version", {}, "'9.9.0'"},
  {"postgis_geos_compiled_version", {}, "postgis_geos_version()"},
  {"postgis_proj_compiled_version", {}, "postgis_proj_version()"},
  {"postgis_liblwgeom_version", {}, "postgis_lib_version()"},
  {"postgis_libjson_version", {}, "NULL::text"},
  {"postgis_libprotobuf_version", {}, "NULL::text"},
  {"postgis_libxml_version", {}, "NULL::text"},
  {"postgis_wagyu_version", {}, "NULL::text"},
  {"postgis_addbbox", {{"geom"}}, "geom"},
  {"postgis_dropbbox", {{"geom"}}, "geom"},
  {"postgis_hasbbox", {{"geom"}}, "CASE WHEN geom IS NOT NULL THEN false END"},
  {"geomfromewkt", {{"ewkt"}}, "st_geomfromewkt(ewkt)"},
  {"geomfromewkb", {{"ewkb"}}, "st_geomfromewkb(ewkb)"},
  {"st_area2d", {{"geom"}}, "st_area(geom::geometry)"},
  {"box3dtobox", {{"box"}}, "box::box3d::box"},
  {"get_proj4_from_srid",
   {{"id"}},
   "(SELECT s.proj FROM sdb_coordinate_systems() s WHERE s.srid = id "
   "AND s.auth_name <> 'OGC')"},
  {"postgis_full_version",
   {},
   "format('POSTGIS=\"%s SereneDB\" PGSQL=\"%s\" GEOS=\"%s\" PROJ=\"%s\"', "
   "postgis_lib_version(), "
   "current_setting('server_version_num')::integer // 10000 * 10, "
   "postgis_geos_version(), postgis_proj_version())"},
  {"find_srid",
   {{"schema_name"}, {"table_name"}, {"column_name"}},
   "coalesce((SELECT g.srid FROM pg_catalog.geometry_columns g WHERE "
   "g.f_table_schema = schema_name AND g.f_table_name = table_name AND "
   "g.f_geometry_column = column_name), error('find_srid() - could not find "
   "the geometry column'))"},
  {.name = "st_findextent",
   .parameters = {{"schema_name"}, {"table_name"}, {"column_name"}},
   .expression =
     "(SELECT e FROM query('SELECT st_extent(' || quote_ident(column_name) || "
     "'::geometry) AS e FROM ' || concat_ws('.', quote_ident(schema_name), "
     "quote_ident(table_name))))"},
  {"st_findextent",
   {{"table_name"}, {"column_name"}},
   "st_findextent(NULL, table_name, column_name)"},
  {.name = "st_estimatedextent",
   .parameters = {{"schema_name"},
                  {"table_name"},
                  {"column_name"},
                  {.name = "parent_only", .default_value = "false"}},
   .expression =
     "(SELECT CASE WHEN isfinite(e.x_min) AND isfinite(e.x_max) "
     "AND isfinite(e.y_min) AND isfinite(e.y_max) THEN "
     "st_makebox2d(st_point(CASE WHEN e.x_min > e.x_max THEN -180 "
     "ELSE e.x_min END, e.y_min), st_point(CASE WHEN e.x_min > e.x_max "
     "THEN 180 ELSE e.x_max END, e.y_max)) END FROM (SELECT "
     "s.extent::STRUCT(x_min DOUBLE, y_min DOUBLE, x_max DOUBLE, y_max DOUBLE) "
     "AS e FROM query('SELECT stats(' || quote_ident(column_name) || ') AS s "
     "FROM ' || concat_ws('.', quote_ident(schema_name), "
     "quote_ident(table_name)) || ' LIMIT 1')))"},
  {"st_estimatedextent",
   {{"table_name"}, {"column_name"}},
   "st_estimatedextent(NULL, table_name, column_name)"},
  {.name = "st_squaregrid",
   .parameters = {{"size"}, {"bounds"}},
   .expression = "unnest(sdb_square_grid(size, bounds))",
   .returns_record = true},
  {.name = "st_hexagongrid",
   .parameters = {{"size"}, {"bounds"}},
   .expression = "unnest(sdb_hexagon_grid(size, bounds))",
   .returns_record = true},
  {.name = "st_subdivide",
   .parameters = {{"geom"},
                  {.name = "maxvertices", .default_value = "256"},
                  {.name = "gridsize", .default_value = "-1"}},
   .expression = "unnest(sdb_subdivide(geom, maxvertices, gridsize))"},
  {"md5_number_upper",
   {{"param"}},
   "((md5_number(param)::bit::varchar)[65:])::bit::uint64"},
  {"md5_number_lower",
   {{"param"}},
   "((md5_number(param)::bit::varchar)[:64])::bit::uint64"},

  {"get_block_size",
   {{"db_name"}},
   "(SELECT block_size FROM pragma_database_size() "
   "WHERE database_name = db_name)"},

  {.name = "histogram_values",
   .parameters = {{"source"},
                  {"col_name"},
                  {.name = "bin_count", .default_value = "10"},
                  {.name = "technique", .default_value = "'auto'"}},
   .query = R"(WITH bins AS (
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
  {.name = "histogram",
   .parameters = {{"source"},
                  {"col_name"},
                  {.name = "bin_count", .default_value = "10"},
                  {.name = "technique", .default_value = "'auto'"}},
   .query = R"(SELECT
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
  {.name = "postgis_srs_all",
   .query = "SELECT auth_name, auth_code AS auth_srid, description AS srname, "
            "wkt1 AS srtext, proj AS proj4text, "
            "ST_SetSRID(ST_MakePoint(west, south), 4326) AS point_sw, "
            "ST_SetSRID(ST_MakePoint(east, north), 4326) AS point_ne "
            "FROM sdb_coordinate_systems() "
            "WHERE auth_name <> 'OGC' AND kind <> 'geocentric' "
            "AND NOT deprecated"},
  {.name = "postgis_srs",
   .parameters = {{"authority"}, {"code"}},
   .query = "SELECT s.auth_name, s.auth_code AS auth_srid, "
            "s.description AS srname, s.wkt1 AS srtext, s.proj AS proj4text, "
            "ST_SetSRID(ST_MakePoint(s.west, s.south), 4326) AS point_sw, "
            "ST_SetSRID(ST_MakePoint(s.east, s.north), 4326) AS point_ne "
            "FROM (SELECT 1) one LEFT JOIN sdb_coordinate_systems() s "
            "ON s.srid = try_cast(code AS integer) "
            "AND s.auth_name = upper(authority) AND s.auth_code = code"},
  {.name = "postgis_srs_codes",
   .parameters = {{"authority"}},
   .expression = "unnest((SELECT list(s.auth_code ORDER BY s.srid) "
                 "FROM sdb_coordinate_systems() s "
                 "WHERE s.auth_name = upper(authority) "
                 "AND s.kind <> 'geocentric' AND NOT s.deprecated))"},
  {.name = "postgis_srs_search",
   .parameters = {{"bounds"}, {.name = "authname", .default_value = "'EPSG'"}},
   .query = "SELECT s.auth_name, s.auth_code AS auth_srid, "
            "s.description AS srname, s.wkt1 AS srtext, s.proj AS proj4text, "
            "ST_SetSRID(ST_MakePoint(s.west, s.south), 4326) AS point_sw, "
            "ST_SetSRID(ST_MakePoint(s.east, s.north), 4326) AS point_ne "
            "FROM sdb_coordinate_systems() s "
            "WHERE s.kind = 'projected' AND s.body = 'Earth' "
            "AND NOT s.deprecated "
            "AND s.auth_name = upper(authname) "
            "AND s.south <= ST_YMin(bounds) AND s.north >= ST_YMax(bounds) "
            "AND CASE WHEN s.west <= s.east "
            "THEN s.west <= ST_XMin(bounds) AND s.east >= ST_XMax(bounds) "
            "ELSE s.west <= ST_XMin(bounds) OR s.east >= ST_XMax(bounds) END "
            "ORDER BY (s.east - s.west + CASE WHEN s.west > s.east THEN 360 "
            "ELSE 0 END) * (s.north - s.south), s.srid"},
  {.name = "sdb_logs_parsed",
   .parameters = {{"log_type"}},
   .query = "SELECT * EXCLUDE (message), "
            "UNNEST(parse_sdb_log_message(log_type, message)) "
            "FROM sdb_logs(denormalized_table = 1) WHERE type ILIKE log_type"},
  {.name = "sdb_profiling_settings",
   .query = "SELECT name, value, description FROM sdb_settings() "
            "WHERE name IN ('enable_profiling', 'profiling_coverage', "
            "'profiling_output', 'tracked_metrics')"},
};

constexpr std::string_view kListAggregates[] = {
  "any_value",   "approx_count_distinct",
  "avg",         "bit_and",
  "bit_or",      "bit_xor",
  "bool_and",    "bool_or",
  "count",       "entropy",
  "first",       "histogram",
  "kurtosis",    "kurtosis_pop",
  "last",        "mad",
  "max",         "median",
  "min",         "mode",
  "product",     "sem",
  "skewness",    "stddev_pop",
  "stddev_samp", "string_agg",
  "sum",         "var_pop",
  "var_samp",
};

}  // namespace

void RegisterDefaultMacros(BuiltinFunctions& builtins) {
  for (const auto& macro : kMacros) {
    builtins.AddMacro(macro);
  }
  for (const auto aggregate : kListAggregates) {
    builtins.AddMacro({
      .name = absl::StrCat("list_", aggregate),
      .parameters = {{"l"}},
      .expression = absl::StrCat("list_aggr(l, '", aggregate, "')"),
    });
  }
}

}  // namespace duckdb
