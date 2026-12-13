#include "iresearch/common/string_util.hpp"
#include "iresearch/function/pragma/pragma_functions.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/keyword_helper.hpp"

namespace duckdb {

string PragmaShowTables(ClientContext &context, const string &database, const string &schema, optional_idx schema_oid) {
	auto &config = DBConfig::GetConfig(context);
	string where_clause = "";
	vector<string> where_conditions;
	if (schema_oid.IsValid()) {
		// the schema was resolved to a (possibly nested) schema entry - filter on its oid
		where_conditions.push_back(StringUtil::Format("schema_oid = %llu", schema_oid.GetIndex()));
	} else {
		if (!database.empty()) {
			where_conditions.push_back(StringUtil::Format("lower(database_name) = lower(%s)", SQLString(database)));
		}
		if (!schema.empty()) {
			where_conditions.push_back(StringUtil::Format("lower(schema_name) = lower(%s)", SQLString(schema)));
		}
	}
	if (where_conditions.empty()) {
		where_conditions.push_back("in_search_path(database_name, schema_name)");
	}
	where_clause = "WHERE " + StringUtil::Join(where_conditions, " AND ");

	// clang-format off
	string query = R"EOF(
	with "tables" as
	(
		SELECT table_name as "name"
		FROM )EOF" + config.SystemObjectName("tables") + R"EOF(
		)EOF" + where_clause + R"EOF(
	), "views" as
	(
		SELECT view_name as "name"
		FROM )EOF" + config.SystemObjectName("views") + R"EOF(
		)EOF" + where_clause + R"EOF(
	), db_objects as
	(
		SELECT "name" FROM "tables"
		UNION ALL
		SELECT "name" FROM "views"
	)
	SELECT "name"
	FROM db_objects
	ORDER BY "name";)EOF";

	return query;
	// clang-format on
}

static string PragmaShowTables(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTables(context);
}

string PragmaShowTablesExpanded(ClientContext &context) {
	auto &config = DBConfig::GetConfig(context);
	return StringUtil::Format(R"(
	SELECT
		t.database_name AS database,
		t.schema_name AS schema,
		t.table_name AS name,
		LIST(c.column_name order by c.column_index) AS column_names,
		LIST(c.data_type order by c.column_index) AS column_types,
		FIRST(t.temporary) AS temporary,
	FROM %s t
	JOIN %s c
	USING (table_oid)
	GROUP BY database, schema, name

	UNION ALL

	SELECT
		v.database_name AS database,
		v.schema_name AS schema,
		v.view_name AS name,
		LIST(c.column_name order by c.column_index) AS column_names,
		LIST(c.data_type order by c.column_index) AS column_types,
		FIRST(v.temporary) AS temporary,
	FROM %s v
	JOIN %s c
	ON (v.view_oid=c.table_oid)
	GROUP BY database, schema, name

	ORDER BY database, schema, name
	)",
	                          config.SystemObjectName("tables"), config.SystemObjectName("columns"),
	                          config.SystemObjectName("views"), config.SystemObjectName("columns"));
}

static string PragmaShowTablesExpanded(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTablesExpanded(context);
}

string PragmaShowDatabases(ClientContext &context) {
	return StringUtil::Format("SELECT database_name FROM %s() WHERE NOT internal ORDER BY database_name;",
	                          DBConfig::GetConfig(context).SystemObjectName("databases"));
}

static string PragmaShowDatabases(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowDatabases(context);
}

string PragmaShowVariables(ClientContext &context) {
	return StringUtil::Format("SELECT * FROM %s() ORDER BY name",
	                          DBConfig::GetConfig(context).SystemObjectName("variables"));
}

static string PragmaFunctionsQuery(ClientContext &context, const FunctionParameters &parameters) {
	return StringUtil::Format("SELECT function_name AS name, upper(function_type) AS type, parameter_types AS "
	                          "parameters, varargs, return_type, has_side_effects AS side_effects"
	                          " FROM %s()"
	                          " WHERE function_type IN ('scalar', 'aggregate')"
	                          " ORDER BY 1;",
	                          DBConfig::GetConfig(context).SystemObjectName("functions"));
}

static string PragmaVersion(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_version();";
}

static string PragmaPlatform(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_platform();";
}

static string PragmaDatabaseSize(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_database_size();";
}

static string PragmaStorageInfo(ClientContext &context, const FunctionParameters &parameters) {
	return StringUtil::Format("SELECT * FROM pragma_storage_info(%s);", SQLString(parameters.values[0].ToString()));
}

static string PragmaUserAgent(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_user_agent()";
}

void PragmaQueries::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(PragmaFunction::PragmaCall(
	    "storage_info", PragmaStorageInfo, FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaStatement("show_tables", PragmaShowTables));
	set.AddFunction(PragmaFunction::PragmaStatement("show_tables_expanded", PragmaShowTablesExpanded));
	set.AddFunction(PragmaFunction::PragmaStatement("show_databases", PragmaShowDatabases));
	set.AddFunction(PragmaFunction::PragmaStatement("version", PragmaVersion));
	set.AddFunction(PragmaFunction::PragmaStatement("platform", PragmaPlatform));
	set.AddFunction(PragmaFunction::PragmaStatement("database_size", PragmaDatabaseSize));
	set.AddFunction(PragmaFunction::PragmaStatement("functions", PragmaFunctionsQuery));
	set.AddFunction(PragmaFunction::PragmaStatement("user_agent", PragmaUserAgent));
}

} // namespace duckdb
