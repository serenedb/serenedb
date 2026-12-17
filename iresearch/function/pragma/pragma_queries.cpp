#include "iresearch/function/pragma/pragma_functions.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/substitute.h>

namespace duckdb {

std::string PragmaShowTables(ClientContext &context, std::string_view database, std::string_view schema,
                        optional_idx schema_oid) {
	std::vector<std::string> where_conditions;
	if (schema_oid.IsValid()) {
		// the schema was resolved to a (possibly nested) schema entry - filter on its oid
		where_conditions.push_back(absl::StrCat("schema_oid = ", schema_oid.GetIndex()));
	} else {
		if (!database.empty()) {
			where_conditions.push_back(
			    absl::StrCat("lower(database_name) = lower(", SQLString::ToString(database), ")"));
		}
		if (!schema.empty()) {
			where_conditions.push_back(absl::StrCat("lower(schema_name) = lower(", SQLString::ToString(schema), ")"));
		}
	}
	if (where_conditions.empty()) {
		where_conditions.push_back("in_search_path(database_name, schema_name)");
	}
	const auto where_clause = absl::StrCat("WHERE ", absl::StrJoin(where_conditions, " AND "));

	// clang-format off
	return absl::Substitute(R"EOF(
	with "tables" as
	(
		SELECT table_name as "name"
		FROM sdb_tables
		$0
	), "views" as
	(
		SELECT view_name as "name"
		FROM sdb_views
		$0
	), db_objects as
	(
		SELECT "name" FROM "tables"
		UNION ALL
		SELECT "name" FROM "views"
	)
	SELECT "name"
	FROM db_objects
	ORDER BY "name";)EOF",
	                        where_clause);
	// clang-format on
}

static std::string PragmaShowTables(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTables(context);
}

std::string PragmaShowTablesExpanded(ClientContext &context) {
	return R"(
	SELECT
		t.database_name AS database,
		t.schema_name AS schema,
		t.table_name AS name,
		LIST(c.column_name order by c.column_index) AS column_names,
		LIST(c.data_type order by c.column_index) AS column_types,
		FIRST(t.temporary) AS temporary,
	FROM sdb_tables t
	JOIN sdb_columns c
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
	FROM sdb_views v
	JOIN sdb_columns c
	ON (v.view_oid=c.table_oid)
	GROUP BY database, schema, name

	ORDER BY database, schema, name
	)";
}

static std::string PragmaShowTablesExpanded(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTablesExpanded(context);
}

std::string PragmaShowDatabases(ClientContext &context) {
	return "SELECT database_name FROM sdb_databases() WHERE NOT internal ORDER BY database_name;";
}

static std::string PragmaShowDatabases(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowDatabases(context);
}

std::string PragmaShowVariables(ClientContext &context) {
	return "SELECT * FROM sdb_variables() ORDER BY name";
}

static std::string PragmaFunctionsQuery(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT function_name AS name, upper(function_type) AS type, parameter_types AS "
	       "parameters, varargs, return_type, has_side_effects AS side_effects"
	       " FROM sdb_functions()"
	       " WHERE function_type IN ('scalar', 'aggregate')"
	       " ORDER BY 1;";
}

static std::string PragmaVersion(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_version();";
}

static std::string PragmaPlatform(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_platform();";
}

static std::string PragmaDatabaseSize(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_database_size();";
}

static std::string PragmaStorageInfo(ClientContext &context, const FunctionParameters &parameters) {
	return absl::StrCat("SELECT * FROM pragma_storage_info(", SQLString::ToString(parameters.values[0].ToString()),
	                    ");");
}

static std::string PragmaUserAgent(ClientContext &context, const FunctionParameters &parameters) {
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
