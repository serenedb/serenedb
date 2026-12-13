#include "iresearch/duckdb.hpp"

#include "iresearch/json/json_common.hpp"
#include "iresearch/json/json_functions.hpp"

#include "iresearch/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "iresearch/catalog/default/default_functions.hpp"
#include "iresearch/function/copy_function.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/function/built_in_functions.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/main/builtins.hpp"

namespace duckdb {

static const DefaultMacro JSON_MACROS[] = {
    {DEFAULT_SCHEMA, "json_group_array",
     "(x) AS CAST('[' || string_agg(CASE WHEN x IS NULL THEN 'null'::JSON ELSE to_json(x) END, ',') || ']' AS JSON)"},
    {DEFAULT_SCHEMA, "json_group_object",
     "(n, v) AS CAST('{' || string_agg(CASE WHEN n IS NULL THEN error('json_group_object key cannot be NULL') ELSE "
     "to_json(n::VARCHAR) END || ':' || CASE WHEN v IS NULL THEN 'null'::JSON ELSE to_json(v) END, ',') || '}' AS "
     "JSON)"},
    {DEFAULT_SCHEMA, "json_group_structure", "(x) AS json_structure(json_group_array(x))->0"},
    {DEFAULT_SCHEMA, "json", "(x) AS json_extract(x, '$')"},
    {DEFAULT_SCHEMA, "json_copy_strftime_if_date", "(x, format) AS x, (x DATE, format) AS strftime(x, format);"},
    {DEFAULT_SCHEMA, "json_copy_strftime_if_timestamp",
     "(x, format) AS x, (x TIMESTAMP, format) AS strftime(x, format), "
     "(x TIMESTAMP_NS, format) AS strftime(x, format), "
     "(x TIMESTAMP_MS, format) AS strftime(x, format), "
     "(x TIMESTAMP_S, format) AS strftime(x, format), "
     "(x TIMESTAMPTZ, format) AS strftime(x, format), "
     "(x TIMESTAMPTZ_NS, format) AS strftime(x, format);"},
    {nullptr, nullptr, nullptr}};

void RegisterJson(BuiltinFunctions &loader) {
	// JSON settings
	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	config.AddExtensionOption(
	    "json_geometry_format",
	    "How GEOMETRY values are written to JSON: 'wkt' for Well-Known Text, or 'geojson' for GeoJSON geometry "
	    "objects. COPY ... TO ... (FORMAT GEOJSON) always writes GeoJSON regardless of this setting.",
	    LogicalType::VARCHAR, Value("wkt"), JSONFunctions::ValidateGeometryFormat);
	config.AddExtensionOption(
	    "json_strict_paths",
	    "Whether the JSON path functions (->, ->>, json_extract, json_value, ...) reject a malformed "
	    "document even when the error is outside the part they read",
	    LogicalType::BOOLEAN, Value::BOOLEAN(false));

	// JSON type
	auto json_type = LogicalType::JSON();
	loader.AddType(LogicalType::JSON_TYPE_NAME, std::move(json_type));

	// JSON casts
	JSONFunctions::RegisterSimpleCastFunctions(loader);
	JSONFunctions::RegisterJSONCreateCastFunctions(loader);
	JSONFunctions::RegisterJSONTransformCastFunctions(loader);

	// JSON scalar functions
	for (auto &fun : JSONFunctions::GetScalarFunctions()) {
		loader.AddFunction(fun);
	}

	// JSON table functions
	for (auto &fun : JSONFunctions::GetTableFunctions()) {
		loader.AddFunction(fun);
	}

	// JSON pragma functions
	for (auto &fun : JSONFunctions::GetPragmaFunctions()) {
		loader.AddFunction(fun);
	}

	// JSON replacement scan
	DBConfig::GetConfig(loader.GetDatabaseInstance())
	    .replacement_scans.emplace_back(JSONFunctions::ReadJSONReplacement);

	// JSON copy function
	auto copy_fun = JSONFunctions::GetJSONCopyFunction();
	loader.AddFunction(copy_fun);
	copy_fun.extension = "ndjson";
	copy_fun.SetName("ndjson");
	loader.AddFunction(copy_fun);
	copy_fun.extension = "jsonl";
	copy_fun.SetName("jsonl");
	loader.AddFunction(copy_fun);

	// GeoJSON copy function
	auto geojson_copy_fun = JSONFunctions::GetGeoJSONCopyFunction();
	loader.AddFunction(geojson_copy_fun);
	geojson_copy_fun.extension = "geojsonl";
	geojson_copy_fun.SetName("geojsonl");
	loader.AddFunction(geojson_copy_fun);

	for (idx_t index = 0; JSON_MACROS[index].name != nullptr; index++) {
		auto info = DefaultFunctionGenerator::CreateInternalMacroInfo(JSON_MACROS[index]);
		loader.AddFunction(*info);
	}
}

} // namespace duckdb
