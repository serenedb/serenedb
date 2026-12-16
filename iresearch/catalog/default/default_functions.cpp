#include "iresearch/catalog/default/default_functions.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/parsed_expression_iterator.hpp"
#include "iresearch/function/scalar_macro_function.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/statement/create_statement.hpp"
#include "iresearch/catalog/catalog_entry/scalar_macro_catalog_entry.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/common/case_insensitive_map.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>

namespace duckdb {

static const DefaultMacro internal_macros[] = {
    {DEFAULT_SCHEMA, "current_catalog", "() AS main.current_database()"},
    {DEFAULT_SCHEMA, "user", "() AS current_user"},
    {"pg_catalog", "pg_sleep", "(seconds) AS sleep_ms(CAST(seconds * 1000 AS BIGINT))"},
    {DEFAULT_SCHEMA, "if", "(a, b, c) AS CASE WHEN a THEN b ELSE c END"},
    {DEFAULT_SCHEMA, "assert_true",
     "(condition) AS CASE WHEN condition THEN NULL ELSE error('Assertion failed', 'P0004') END, "
     "(condition, message) AS CASE WHEN condition THEN NULL ELSE "
     "error(COALESCE('Assertion: ' || message, 'Assertion failed'), 'P0004') END"},
    {DEFAULT_SCHEMA, "list_append", "(l, e) AS list_concat(l, list_value(e))"},
    {DEFAULT_SCHEMA, "array_append", "(arr, el) AS list_append(arr, el)"},
    {DEFAULT_SCHEMA, "list_prepend", "(e, l) AS list_concat(list_value(e), l)"},
    {DEFAULT_SCHEMA, "array_prepend", "(el, arr) AS list_prepend(el, arr)"},
    {DEFAULT_SCHEMA, "array_pop_back", "(arr) AS arr[:LEN(arr)-1]"},
    {DEFAULT_SCHEMA, "array_pop_front", "(arr) AS arr[2:]"},
    {DEFAULT_SCHEMA, "array_push_back", "(arr, e) AS list_concat(arr, list_value(e))"},
    {DEFAULT_SCHEMA, "array_push_front", "(arr, e) AS list_concat(list_value(e), arr)"},
    {DEFAULT_SCHEMA, "array_to_string",
     "(arr, sep) AS case len(arr::varchar[]) when 0 then '' else list_aggr(arr::varchar[], 'string_agg', sep) end, "
     "(arr, sep, null_string) AS case when arr is null or sep is null then null else "
     "coalesce(list_aggr(list_transform(arr::varchar[], lambda x: coalesce(x, null_string)), 'string_agg', sep), '') "
     "end"},
    // Test default parameters
    {DEFAULT_SCHEMA, "array_to_string_comma_default",
     "(arr, sep := ',') AS case len(arr::varchar[]) when 0 then '' else list_aggr(arr::varchar[], 'string_agg', sep) "
     "end"},

    {DEFAULT_SCHEMA, "generate_subscripts",
     "(arr, dim := 1, reverse := false) AS unnest(CASE WHEN reverse THEN generate_series(array_length(arr, dim), 1, "
     "-1) ELSE generate_series(1, array_length(arr, dim)) END)"},
    {DEFAULT_SCHEMA, "fdiv", "(x, y) AS floor(x/y)"},
    {DEFAULT_SCHEMA, "fmod", "(x, y) AS (x-y*floor(x/y))"},
    {DEFAULT_SCHEMA, "geomean", "(x) AS exp(avg(ln(x)))"},
    {DEFAULT_SCHEMA, "geometric_mean", "(x) AS geomean(x)"},

    {DEFAULT_SCHEMA, "weighted_avg",
     "(value, weight) AS SUM(value * weight) / SUM(CASE WHEN value IS NOT NULL THEN weight ELSE 0 END)"},
    {DEFAULT_SCHEMA, "wavg", "(value, weight) AS weighted_avg(value, weight)"},
    {DEFAULT_SCHEMA, "variant_group_array", "(x) AS list(x)::VARIANT"},

    {DEFAULT_SCHEMA, "list_reverse", "(l) AS l[:-:-1]"},
    {DEFAULT_SCHEMA, "array_reverse", "(l) AS list_reverse(l)"},

    // algebraic list aggregates
    {DEFAULT_SCHEMA, "list_avg", "(l) AS list_aggr(l, 'avg')"},
    {DEFAULT_SCHEMA, "list_var_samp", "(l) AS list_aggr(l, 'var_samp')"},
    {DEFAULT_SCHEMA, "list_var_pop", "(l) AS list_aggr(l, 'var_pop')"},
    {DEFAULT_SCHEMA, "list_stddev_pop", "(l) AS list_aggr(l, 'stddev_pop')"},
    {DEFAULT_SCHEMA, "list_stddev_samp", "(l) AS list_aggr(l, 'stddev_samp')"},
    {DEFAULT_SCHEMA, "list_sem", "(l) AS list_aggr(l, 'sem')"},

    // distributive list aggregates
    {DEFAULT_SCHEMA, "list_approx_count_distinct", "(l) AS list_aggr(l, 'approx_count_distinct')"},
    {DEFAULT_SCHEMA, "list_bit_xor", "(l) AS list_aggr(l, 'bit_xor')"},
    {DEFAULT_SCHEMA, "list_bit_or", "(l) AS list_aggr(l, 'bit_or')"},
    {DEFAULT_SCHEMA, "list_bit_and", "(l) AS list_aggr(l, 'bit_and')"},
    {DEFAULT_SCHEMA, "list_bool_and", "(l) AS list_aggr(l, 'bool_and')"},
    {DEFAULT_SCHEMA, "list_bool_or", "(l) AS list_aggr(l, 'bool_or')"},
    {DEFAULT_SCHEMA, "list_count", "(l) AS list_aggr(l, 'count')"},
    {DEFAULT_SCHEMA, "list_entropy", "(l) AS list_aggr(l, 'entropy')"},
    {DEFAULT_SCHEMA, "list_last", "(l) AS list_aggr(l, 'last')"},
    {DEFAULT_SCHEMA, "list_first", "(l) AS list_aggr(l, 'first')"},
    {DEFAULT_SCHEMA, "list_any_value", "(l) AS list_aggr(l, 'any_value')"},
    {DEFAULT_SCHEMA, "list_kurtosis", "(l) AS list_aggr(l, 'kurtosis')"},
    {DEFAULT_SCHEMA, "list_kurtosis_pop", "(l) AS list_aggr(l, 'kurtosis_pop')"},
    {DEFAULT_SCHEMA, "list_min", "(l) AS list_aggr(l, 'min')"},
    {DEFAULT_SCHEMA, "list_max", "(l) AS list_aggr(l, 'max')"},
    {DEFAULT_SCHEMA, "list_product", "(l) AS list_aggr(l, 'product')"},
    {DEFAULT_SCHEMA, "list_skewness", "(l) AS list_aggr(l, 'skewness')"},
    {DEFAULT_SCHEMA, "list_sum", "(l) AS list_aggr(l, 'sum')"},
    {DEFAULT_SCHEMA, "list_string_agg", "(l) AS list_aggr(l, 'string_agg')"},

    // holistic list aggregates
    {DEFAULT_SCHEMA, "list_mode", "(l) AS list_aggr(l, 'mode')"},
    {DEFAULT_SCHEMA, "list_median", "(l) AS list_aggr(l, 'median')"},
    {DEFAULT_SCHEMA, "list_mad", "(l) AS list_aggr(l, 'mad')"},

    // nested list aggregates
    {DEFAULT_SCHEMA, "list_histogram", "(l) AS list_aggr(l, 'histogram')"},

    // map functions
    {DEFAULT_SCHEMA, "map_contains_entry",
     "(map, key, value) AS contains(map_entries(map), {'key': key, 'value': value})"},
    {DEFAULT_SCHEMA, "map_contains_value", "(map, value) AS contains(map_values(map), value)"},

    // date functions
    {DEFAULT_SCHEMA, "date_add", "(date, \"interval\") AS date + interval"},

    // date functions - convenience macro for getting days in month
    {DEFAULT_SCHEMA, "days_in_month", "(date) AS day(last_day(date))"},

    // timestamptz functions
    {DEFAULT_SCHEMA, "ago", "(i) AS current_timestamp - i::interval"},

    // regexp functions
    {DEFAULT_SCHEMA, "regexp_split_to_table", "(text, pattern) AS unnest(string_split_regex(text, pattern))"},

    // storage helper functions
    {DEFAULT_SCHEMA, "get_block_size",
     "(db_name) AS (SELECT block_size FROM pragma_database_size() WHERE database_name = db_name)"},

    // string functions
    {DEFAULT_SCHEMA, "md5_number_upper", "(param) AS ((md5_number(param)::bit::varchar)[65:])::bit::uint64"},
    {DEFAULT_SCHEMA, "md5_number_lower", "(param) AS ((md5_number(param)::bit::varchar)[:64])::bit::uint64"},

    {nullptr, nullptr, nullptr}};

static void MarkBuiltinCalls(ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = expr.Cast<FunctionExpression>();
		auto &name = function.GetQualifiedName();
		if (name.Path().size() > 1 && name.Schema() == DEFAULT_SCHEMA &&
		    (name.Catalog().empty() || name.Catalog() == SYSTEM_CATALOG)) {
			function.SetQualifiedName(QualifiedName(name.Name()));
			function.BuiltinMutable() = true;
		}
	}
	ParsedExpressionIterator::EnumerateChildren(expr, [](ParsedExpression &child) { MarkBuiltinCalls(child); });
}

std::unique_ptr<CreateMacroInfo> DefaultFunctionGenerator::CreateInternalMacroInfo(const DefaultMacro &default_macro) {
	auto parser = Parser::GetBuiltinParser();
	auto bind_info = std::make_unique<CreateMacroInfo>(CatalogType::MACRO_ENTRY);
	// Build a full CREATE MACRO statement and let the parser handle parameters, types, and defaults.
	// macro_definition may contain multiple comma-separated overloads, e.g. "(x) AS x, (x, y) AS x+y".
	auto sql = absl::StrCat("CREATE MACRO __dummy__", default_macro.macro_definition);
	parser.ParseQuery(sql);
	D_ASSERT(parser.statements.size() == 1);
	D_ASSERT(parser.statements[0]->type == StatementType::CREATE_STATEMENT);
	auto &create_stmt = parser.statements[0]->Cast<CreateStatement>();
	D_ASSERT(create_stmt.info->type == CatalogType::MACRO_ENTRY);
	auto &macro_info = create_stmt.info->Cast<CreateMacroInfo>();
	// Default-bind any typed parameters (e.g. DATE, TIMESTAMP) so overload resolution works correctly.
	// TryDefaultBind resolves built-in types without requiring a ClientContext.
	for (auto &macro : macro_info.macros) {
		for (auto &type : macro->types) {
			if (type.IsUnbound()) {
				type = UnboundType::TryDefaultBind(type);
			}
		}
		if (macro->type == MacroType::SCALAR_MACRO) {
			MarkBuiltinCalls(*macro->Cast<ScalarMacroFunction>().expression);
		}
	}
	bind_info->macros = std::move(macro_info.macros);
	bind_info->SetQualifiedName(
	    QualifiedName({Identifier(default_macro.schema)}, Identifier(default_macro.name)));
	bind_info->temporary = true;
	bind_info->internal = true;
	return bind_info;
}

std::unique_ptr<CreateFunctionInfo> DefaultFunctionGenerator::GetDefaultFunction(const Identifier &input_schema,
                                                                           const Identifier &input_name) const {
	// (schema, name) -> macro, built once over the static macro literals: no per-call linear scan.
	using key_t = std::pair<std::string_view, std::string_view>;
	static const absl::flat_hash_map<key_t, const DefaultMacro *, CaseInsensitivePairHash, CaseInsensitivePairEquality>
	    macro_index = [] {
		    absl::flat_hash_map<key_t, const DefaultMacro *, CaseInsensitivePairHash, CaseInsensitivePairEquality> m;
		    for (idx_t index = 0; internal_macros[index].name != nullptr; index++) {
			    auto &macro = internal_macros[index];
			    m.emplace(key_t(macro.schema, macro.name), &macro);
		    }
		    return m;
	    }();
	auto it = macro_index.find(key_t(input_schema.GetIdentifierName(), input_name.GetIdentifierName()));
	if (it == macro_index.end()) {
		return nullptr;
	}
	return CreateInternalMacroInfo(*it->second);
}

DefaultFunctionGenerator::DefaultFunctionGenerator(Catalog &catalog, SchemaCatalogEntry &schema)
    : DefaultGenerator(catalog), schema(schema) {
}

std::unique_ptr<CatalogEntry> DefaultFunctionGenerator::CreateDefaultEntry(ClientContext &context,
                                                                      const Identifier &entry_name) {
	auto info = GetDefaultFunction(schema.name, entry_name);
	if (!info && ServesDefaults(schema.name, DEFAULT_SCHEMA)) {
		info = GetDefaultFunction(DEFAULT_SCHEMA, entry_name);
	}
	if (info) {
		return std::make_unique<ScalarMacroCatalogEntry>(catalog, schema, info->Cast<CreateMacroInfo>());
	}
	return nullptr;
}

std::vector<Identifier> DefaultFunctionGenerator::GetDefaultEntries() {
	std::vector<Identifier> result;
	auto add_entry = [&](const DefaultMacro &macro) {
		if (absl::AsciiStrToLower(macro.name) != macro.name) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Default macro name ", macro.name, " should be lowercase"));
		}
		if (ServesDefaults(schema.name, macro.schema)) {
			result.emplace_back(macro.name);
		}
	};
	for (idx_t index = 0; internal_macros[index].name != nullptr; index++) {
		add_entry(internal_macros[index]);
	}
	return result;
}

} // namespace duckdb
