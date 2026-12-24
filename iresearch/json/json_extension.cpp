#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/json/json_common.hpp"
#include "iresearch/json/json_functions.hpp"
#include "iresearch/main/builtins.hpp"
#include "iresearch/pg/catalog/builtin_types.hpp"

namespace duckdb {
namespace {

struct Macro {
	std::string_view name;
	std::string_view definition;
};

constexpr Macro JSON_MACROS[] = {
    {"json_group_array",
     "(x) AS CAST('[' || string_agg(CASE WHEN x IS NULL THEN 'null'::JSON ELSE to_json(x) END, ',') || ']' AS JSON)"},
    {"json_group_object",
     "(n, v) AS CAST('{' || string_agg(CASE WHEN n IS NULL THEN error('json_group_object key cannot be NULL') ELSE "
     "to_json(n::VARCHAR) END || ':' || CASE WHEN v IS NULL THEN 'null'::JSON ELSE to_json(v) END, ',') || '}' AS "
     "JSON)"},
    {"json_group_structure", "(x) AS json_structure(json_group_array(x))->0"},
    {"json", "(x) AS json_extract(x, '$')"},
    {"json_copy_strftime_if_date", "(x, format) AS x, (x DATE, format) AS strftime(x, format)"},
    {"json_copy_strftime_if_timestamp",
     "(x, format) AS x, (x TIMESTAMP, format) AS strftime(x, format), "
     "(x TIMESTAMP_NS, format) AS strftime(x, format), "
     "(x TIMESTAMP_MS, format) AS strftime(x, format), "
     "(x TIMESTAMP_S, format) AS strftime(x, format), "
     "(x TIMESTAMPTZ, format) AS strftime(x, format), "
     "(x TIMESTAMPTZ_NS, format) AS strftime(x, format)"},
};

} // namespace

void RegisterJson(BuiltinFunctions &loader) {
	loader.AddType("json", LogicalType::JSON(), irs::pg::kJson);

	// JSON casts
	JSONFunctions::RegisterSimpleCastFunctions(loader);
	JSONFunctions::RegisterJSONCreateCastFunctions(loader);
	JSONFunctions::RegisterJSONTransformCastFunctions(loader);

	// JSON scalar functions
	for (auto &fun : JSONFunctions::GetScalarFunctions()) {
		loader.AddFunction(std::move(fun));
	}

	// JSON table functions
	for (auto &fun : JSONFunctions::GetTableFunctions()) {
		loader.AddFunction(std::move(fun));
	}

	// JSON pragma functions
	for (auto &fun : JSONFunctions::GetPragmaFunctions()) {
		loader.AddFunction(std::move(fun));
	}

	const auto add_copy = [&](CopyFunction function, std::initializer_list<const char *> formats) {
		for (const auto format : formats) {
			function.extension = format;
			function.SetName(format);
			loader.AddFunction(function);
		}
	};
	add_copy(JSONFunctions::GetJSONCopyFunction(), {"json", "ndjson", "jsonl"});
	add_copy(JSONFunctions::GetGeoJSONCopyFunction(), {"geojson", "geojsonl"});

	for (const auto &macro : JSON_MACROS) {
		loader.AddMacro(macro.name, macro.definition);
	}
}

} // namespace duckdb
