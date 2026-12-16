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
    {DEFAULT_SCHEMA, "current_role", "() AS 'duckdb'"}, // user name of current execution context
    {DEFAULT_SCHEMA, "current_user", "() AS 'duckdb'"}, // user name of current execution context
    {DEFAULT_SCHEMA, "current_catalog",
     "() AS main.current_database()"},              // name of current database (called "catalog" in the SQL standard)
    {DEFAULT_SCHEMA, "user", "() AS current_user"}, // equivalent to current_user
    {DEFAULT_SCHEMA, "session_user", "() AS 'duckdb'"}, // session user name
    {"pg_catalog", "inet_client_addr", "() AS NULL"},   // address of the remote connection
    {"pg_catalog", "inet_client_port", "() AS NULL"},   // port of the remote connection
    {"pg_catalog", "inet_server_addr", "() AS NULL"},   // address of the local connection
    {"pg_catalog", "inet_server_port", "() AS NULL"},   // port of the local connection
    {"pg_catalog", "pg_my_temp_schema", "() AS 0"},     // OID of session's temporary schema, or 0 if none
    {"pg_catalog", "pg_is_other_temp_schema", "(schema_id) AS false"}, // is schema another session's temporary schema?

    {"pg_catalog", "pg_conf_load_time", "() AS current_timestamp"},        // configuration load time
    {"pg_catalog", "pg_postmaster_start_time", "() AS current_timestamp"}, // server start time

    {"pg_catalog", "pg_typeof", "(expression) AS lower(typeof(expression))"}, // get the data type of any value

    {"pg_catalog", "current_database",
     "() AS system.main.current_database()"}, // name of current database (called "catalog" in the SQL standard)
    {"pg_catalog", "current_query",
     "() AS system.main.current_query()"}, // the currently executing query (NULL if not inside a plpgsql function)
    {"pg_catalog", "current_schema", "() AS system.main.current_schema()"}, // name of current schema
    {"pg_catalog", "current_schemas",
     "(include_implicit) AS system.main.current_schemas(include_implicit)"}, // names of schemas in search path

    // privilege functions
    {"pg_catalog", "has_any_column_privilege",
     "(\"table\", privilege) AS true, (user, \"table\", privilege) AS true"}, // boolean  //does current/named user have
                                                                              // privilege for any column of table
    {"pg_catalog", "has_column_privilege",
     "(\"table\", \"column\", privilege) AS true, (user, \"table\", \"column\", privilege) AS true"}, // boolean  //does
                                                                                                      // current/named
                                                                                                      // user have
                                                                                                      // privilege for
                                                                                                      // column
    {"pg_catalog", "has_database_privilege",
     "(database, privilege) AS true, (user, database, privilege) AS true"}, // boolean  //does current/named user have
                                                                            // privilege for database
    {"pg_catalog", "has_foreign_data_wrapper_privilege",
     "(fdw, privilege) AS true, (user, fdw, privilege) AS true"}, // boolean  //does current/named user have privilege
                                                                  // for foreign-data wrapper
    {"pg_catalog", "has_function_privilege",
     "(function, privilege) AS true, (user, function, privilege) AS true"}, // boolean  //does current/named user have
                                                                            // privilege for function
    {"pg_catalog", "has_language_privilege",
     "(language, privilege) AS true, (user, language, privilege) AS true"}, // boolean  //does current/named user have
                                                                            // privilege for language
    {"pg_catalog", "has_schema_privilege",
     "(schema, privilege) AS true, (user, schema, privilege) AS true"}, // boolean  //does current/named user have
                                                                        // privilege for schema
    {"pg_catalog", "has_sequence_privilege",
     "(sequence, privilege) AS true, (user, sequence, privilege) AS true"}, // boolean  //does current/named user have
                                                                            // privilege for sequence
    {"pg_catalog", "has_server_privilege",
     "(server, privilege) AS true, (user, server, privilege) AS true"}, // boolean  //does current/named user have
                                                                        // privilege for foreign server
    {"pg_catalog", "has_table_privilege",
     "(\"table\", privilege) AS true, (user, \"table\", privilege) AS true"}, // boolean  //does current/named user have
                                                                              // privilege for table
    {"pg_catalog", "has_tablespace_privilege",
     "(tablespace, privilege) AS true, (user, tablespace, privilege) AS true"}, // boolean  //does current/named user
                                                                                // have privilege for tablespace

    // various postgres system functions
    {"pg_catalog", "pg_get_expr", "(pg_node_tree, relation_oid) AS pg_node_tree"},
    {"pg_catalog", "format_pg_type",
     "(logical_type, type_name) AS case upper(logical_type) when 'FLOAT' then 'float4' when 'DOUBLE' then 'float8' "
     "when 'DECIMAL' then 'numeric' when 'ENUM' then lower(type_name) when 'VARCHAR' then 'varchar' when 'BLOB' then "
     "'bytea' when 'TIMESTAMP' then 'timestamp' when 'TIME' then 'time' when 'TIMESTAMP WITH TIME ZONE' then "
     "'timestamptz' when 'TIME WITH TIME ZONE' then 'timetz' when 'SMALLINT' then 'int2' when 'INTEGER' then 'int4' "
     "when 'BIGINT' then 'int8' when 'BOOLEAN' then 'bool' else lower(logical_type) end"},
    {"pg_catalog", "map_to_pg_oid",
     "(type_name) AS case type_name when 'bool' then 16 when 'int16' then 21 when 'int' then 23 when 'bigint' then 20 "
     "when 'date' then 1082 when 'time' then 1083 when 'datetime' then 1114 when 'dec' then 1700 when 'float' then 700 "
     "when 'double' then 701 when 'bpchar' then 1043 when 'binary' then 17 when 'interval' then 1186 when "
     "'timestamptz' then 1184 when 'timestamp with time zone' then 1184 when 'timetz' then 1266 when 'time with time "
     "zone' then 1266 when 'bit' then 1560 when 'guid' then 2950 else null end"}, // map duckdb_oid to pg_oid. If no
                                                                                  // corresponding type, return null

    {"pg_catalog", "pg_has_role",
     "(user, role, privilege) AS true, (role, privilege) AS true"}, // boolean  //does current/named user have privilege
                                                                    // for role

    {"pg_catalog", "col_description", "(table_oid, column_number) AS NULL"}, // get comment for a table column
    {"pg_catalog", "obj_description", "(object_oid, catalog_name) AS NULL"}, // get comment for a database object
    {"pg_catalog", "shobj_description",
     "(object_oid, catalog_name) AS NULL"}, // get comment for a shared database object

    // visibility functions
    {"pg_catalog", "pg_collation_is_visible", "(collation_oid) AS true"},
    {"pg_catalog", "pg_conversion_is_visible", "(conversion_oid) AS true"},
    {"pg_catalog", "pg_function_is_visible", "(function_oid) AS true"},
    {"pg_catalog", "pg_opclass_is_visible", "(opclass_oid) AS true"},
    {"pg_catalog", "pg_operator_is_visible", "(operator_oid) AS true"},
    {"pg_catalog", "pg_opfamily_is_visible", "(opclass_oid) AS true"},
    {"pg_catalog", "pg_table_is_visible", "(table_oid) AS true"},
    {"pg_catalog", "pg_ts_config_is_visible", "(config_oid) AS true"},
    {"pg_catalog", "pg_ts_dict_is_visible", "(dict_oid) AS true"},
    {"pg_catalog", "pg_ts_parser_is_visible", "(parser_oid) AS true"},
    {"pg_catalog", "pg_ts_template_is_visible", "(template_oid) AS true"},
    {"pg_catalog", "pg_type_is_visible", "(type_oid) AS true"},

    {"pg_catalog", "pg_size_pretty", "(bytes) AS format_bytes(bytes)"},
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

struct DefaultSystemMacro {
	DefaultMacro macro;
	const char *references[2];
};

static const DefaultSystemMacro system_macros[] = {
    {{"pg_catalog", "pg_get_viewdef", "(oid) AS (select sql from %s() v where v.view_oid=oid)"}, {"views"}},
    {{"pg_catalog", "pg_get_constraintdef",
      "(constraint_oid) AS (select constraint_text from %s() d_constraint where "
      "d_constraint.table_oid=constraint_oid//1000000 and d_constraint.constraint_index=constraint_oid%%1000000), "
      "(constraint_oid, pretty_bool) AS pg_get_constraintdef(constraint_oid)"},
     {"constraints"}},
    {{"pg_catalog", "format_type",
      "(type_oid, typemod) AS (select format_pg_type(logical_type, type_name) from %s() t where "
      "t.type_oid=format_type.type_oid) || case when typemod>0 then concat('(', typemod//1000, ',', typemod%%1000, "
      "')') else '' end"},
     {"types"}},
    {{nullptr, nullptr, nullptr}, {}}};

struct DefaultMacroEntry {
	const DefaultMacro *macro;
	const char *const *references;
};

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
	static const absl::flat_hash_map<key_t, DefaultMacroEntry, CaseInsensitivePairHash, CaseInsensitivePairEquality>
	    macro_index = [] {
		    absl::flat_hash_map<key_t, DefaultMacroEntry, CaseInsensitivePairHash, CaseInsensitivePairEquality> m;
		    for (idx_t index = 0; internal_macros[index].name != nullptr; index++) {
			    auto &macro = internal_macros[index];
			    m.emplace(key_t(macro.schema, macro.name), DefaultMacroEntry {&macro, nullptr});
		    }
		    for (idx_t index = 0; system_macros[index].macro.name != nullptr; index++) {
			    auto &macro = system_macros[index].macro;
			    m.emplace(key_t(macro.schema, macro.name), DefaultMacroEntry {&macro, system_macros[index].references});
		    }
		    return m;
	    }();
	auto it = macro_index.find(key_t(input_schema.GetIdentifierName(), input_name.GetIdentifierName()));
	if (it == macro_index.end()) {
		return nullptr;
	}
	auto &entry = it->second;
	if (!entry.references) {
		return CreateInternalMacroInfo(*entry.macro);
	}
	auto definition = SystemObjectSQL(entry.macro->macro_definition, entry.references);
	auto macro = *entry.macro;
	macro.macro_definition = definition.c_str();
	return CreateInternalMacroInfo(macro);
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
	for (idx_t index = 0; system_macros[index].macro.name != nullptr; index++) {
		add_entry(system_macros[index].macro);
	}
	return result;
}

} // namespace duckdb
