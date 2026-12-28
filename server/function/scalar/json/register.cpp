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

#include "iresearch/utils/json/path.hpp"
#include "server/catalog/types/builtin.hpp"
#include "server/function/builtin/loader.hpp"
#include "server/function/builtin/modules.hpp"
#include "server/function/copy_function.hpp"
#include "server/function/scalar/json/functions.hpp"

namespace duckdb {
namespace {

constexpr BuiltinMacro JSON_MACROS[] = {
  {"json_group_array",
   {{"x"}},
   "CAST('[' || string_agg(CASE WHEN x IS NULL THEN 'null'::JSON ELSE "
   "to_json(x) END, ',') || ']' AS JSON)"},
  {"json_group_object",
   {{"n"}, {"v"}},
   "CAST('{' || string_agg(CASE WHEN n IS NULL THEN error('json_group_object "
   "key cannot be NULL') ELSE "
   "to_json(n::VARCHAR) END || ':' || CASE WHEN v IS NULL THEN 'null'::JSON "
   "ELSE to_json(v) END, ',') || '}' AS "
   "JSON)"},
  {"json_group_structure", {{"x"}}, "json_structure(json_group_array(x))->0"},
  {"json", {{"x", "varchar"}}, "json_extract(x, '$')"},
  {"json", {{"x", "json"}}, "json_extract(CAST(x AS VARCHAR), '$')"},
  {"json_copy_strftime_if_date", {{"x"}, {"format"}}, "x"},
  {"json_copy_strftime_if_date",
   {{"x", "date"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp", {{"x"}, {"format"}}, "x"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamp"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamp_ns"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamp_ms"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamp_s"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamptz"}, {"format"}},
   "strftime(x, format)"},
  {"json_copy_strftime_if_timestamp",
   {{"x", "timestamptz_ns"}, {"format"}},
   "strftime(x, format)"},
};

}  // namespace

void RegisterJson(BuiltinFunctions& loader) {
  loader.AddType("json", LogicalType::JSON(), irs::pg::kJson);

  // JSON casts
  JSONFunctions::RegisterSimpleCastFunctions(loader);
  JSONFunctions::RegisterJSONCreateCastFunctions(loader);
  JSONFunctions::RegisterJSONTransformCastFunctions(loader);

  // JSON scalar functions
  for (auto& fun : JSONFunctions::GetScalarFunctions()) {
    loader.AddFunction(std::move(fun));
  }

  // JSON table functions
  for (auto& fun : JSONFunctions::GetTableFunctions()) {
    loader.AddFunction(std::move(fun));
  }

  // JSON pragma functions
  for (auto& fun : JSONFunctions::GetPragmaFunctions()) {
    loader.AddFunction(std::move(fun));
  }

  const auto add_copy = [&](CopyFunction function,
                            std::initializer_list<const char*> formats) {
    for (const auto format : formats) {
      function.extension = format;
      function.SetName(format);
      loader.AddFunction(function);
    }
  };
  add_copy(JSONFunctions::GetJSONCopyFunction(), {"json", "ndjson", "jsonl"});
  add_copy(JSONFunctions::GetGeoJSONCopyFunction(), {"geojson", "geojsonl"});

  for (const auto& macro : JSON_MACROS) {
    loader.AddMacro(macro);
  }
}

}  // namespace duckdb
