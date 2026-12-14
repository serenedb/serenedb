#include "iresearch/common/assert.hpp"
#include "iresearch/catalog/catalog_search_path.hpp"
#include "iresearch/common/constants.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/function/pragma/pragma_functions.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/parser/qualified_name.hpp"
#include "iresearch/parser/statement/copy_statement.hpp"
#include "iresearch/parser/statement/export_statement.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/common/enums/on_entry_not_found.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/substitute.h>

namespace duckdb {

static std::string PragmaTableInfo(ClientContext &context, const FunctionParameters &parameters) {
	return absl::StrCat("SELECT * FROM pragma_table_info(", SQLString::ToString(parameters.values[0].ToString()),
	                    ");");
}

std::string PragmaShowTables(ClientContext &context, std::string_view database, std::string_view schema,
                        optional_idx schema_oid) {
	auto &config = DBConfig::GetConfig(context);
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
		FROM $0
		$1
	), "views" as
	(
		SELECT view_name as "name"
		FROM $2
		$1
	), db_objects as
	(
		SELECT "name" FROM "tables"
		UNION ALL
		SELECT "name" FROM "views"
	)
	SELECT "name"
	FROM db_objects
	ORDER BY "name";)EOF",
	                        config.SystemObjectName("tables"), where_clause, config.SystemObjectName("views"));
	// clang-format on
}

static std::string PragmaShowTables(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTables(context);
}

std::string PragmaShowTablesExpanded(ClientContext &context) {
	auto &config = DBConfig::GetConfig(context);
	return absl::Substitute(R"(
	SELECT
		t.database_name AS database,
		t.schema_name AS schema,
		t.table_name AS name,
		LIST(c.column_name order by c.column_index) AS column_names,
		LIST(c.data_type order by c.column_index) AS column_types,
		FIRST(t.temporary) AS temporary,
	FROM $0 t
	JOIN $1 c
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
	FROM $2 v
	JOIN $1 c
	ON (v.view_oid=c.table_oid)
	GROUP BY database, schema, name

	ORDER BY database, schema, name
	)",
	                        config.SystemObjectName("tables"), config.SystemObjectName("columns"),
	                        config.SystemObjectName("views"));
}

static std::string PragmaShowTablesExpanded(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowTablesExpanded(context);
}

std::string PragmaShowDatabases(ClientContext &context) {
	return absl::StrCat("SELECT database_name FROM ", DBConfig::GetConfig(context).SystemObjectName("databases"),
	                    "() WHERE NOT internal ORDER BY database_name;");
}

static std::string PragmaShowDatabases(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShowDatabases(context);
}

std::string PragmaShowVariables(ClientContext &context) {
	return absl::StrCat("SELECT * FROM ", DBConfig::GetConfig(context).SystemObjectName("variables"),
	                    "() ORDER BY name");
}

static std::string PragmaDatabaseList(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_database_list;";
}

static std::string PragmaCollations(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_collations() ORDER BY 1;";
}

static std::string PragmaFunctionsQuery(ClientContext &context, const FunctionParameters &parameters) {
	return absl::StrCat("SELECT function_name AS name, upper(function_type) AS type, parameter_types AS "
	                    "parameters, varargs, return_type, has_side_effects AS side_effects"
	                    " FROM ",
	                    DBConfig::GetConfig(context).SystemObjectName("functions"),
	                    "()"
	                    " WHERE function_type IN ('scalar', 'aggregate')"
	                    " ORDER BY 1;");
}

std::string PragmaShow(std::string_view table_name) {
	return absl::StrCat("SELECT * FROM pragma_show(", SQLString::ToString(table_name), ");");
}

static std::string PragmaShow(ClientContext &context, const FunctionParameters &parameters) {
	return PragmaShow(parameters.values[0].ToString());
}

static std::string PragmaVersion(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_version();";
}

static std::string PragmaPlatform(ClientContext &context, const FunctionParameters &parameters) {
	return "SELECT * FROM pragma_platform();";
}

static std::string PragmaImportDatabase(ClientContext &context, const FunctionParameters &parameters) {
	auto &fs = FileSystem::GetFileSystem(context);

	const auto directory = parameters.values[0].ToString();
	std::string final_query;
	// read the "schema.sql" and "load.sql" files
	constexpr std::string_view files[] = {"schema.sql", "load.sql"};
	for (auto file : files) {
		auto file_path = fs.JoinPath(directory, file);
		auto handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ);
		auto fsize = fs.GetFileSize(*handle);
		std::string query;
		query.resize_and_overwrite(UnsafeNumericCast<size_t>(fsize), [&](char *buffer, size_t size) {
			fs.Read(*handle, buffer, fsize);
			return size;
		});
		// Replace the placeholder with the path provided to IMPORT
		if (file == "load.sql") {
			auto parser = Parser::GetBuiltinParser();
			parser.ParseQuery(query);
			auto copy_statements = std::move(parser.statements);
			query.clear();
			for (auto &statement_p : copy_statements) {
				D_ASSERT(statement_p->type == StatementType::COPY_STATEMENT);
				auto &statement = statement_p->Cast<CopyStatement>();
				auto &info = *statement.info;
				info.GetQualifiedNameMutable().ShowMainSchema();
				auto file_name = fs.ExtractName(info.file_path);
				info.file_path = fs.JoinPath(directory, file_name);
				absl::StrAppend(&query, statement.ToString(), ";");
			}
		}
		final_query += query;
	}
	return final_query;
}

static std::string PragmaCopyDatabase(ClientContext &context, const FunctionParameters &parameters) {
	return absl::Substitute("COPY FROM DATABASE $0 TO $1 (SCHEMA);\nCOPY FROM DATABASE $0 TO $1 (DATA);",
	                        SQLIdentifier::ToString(parameters.values[0].ToString()),
	                        SQLIdentifier::ToString(parameters.values[1].ToString()));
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
	    "table_info", PragmaTableInfo, FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaCall(
	    "storage_info", PragmaStorageInfo, FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaStatement("show_tables", PragmaShowTables));
	set.AddFunction(PragmaFunction::PragmaStatement("show_tables_expanded", PragmaShowTablesExpanded));
	set.AddFunction(PragmaFunction::PragmaStatement("show_databases", PragmaShowDatabases));
	set.AddFunction(PragmaFunction::PragmaStatement("database_list", PragmaDatabaseList));
	set.AddFunction(PragmaFunction::PragmaStatement("collations", PragmaCollations));
	set.AddFunction(PragmaFunction::PragmaCall(
	    "show", PragmaShow, FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaStatement("version", PragmaVersion));
	set.AddFunction(PragmaFunction::PragmaStatement("platform", PragmaPlatform));
	set.AddFunction(PragmaFunction::PragmaStatement("database_size", PragmaDatabaseSize));
	set.AddFunction(PragmaFunction::PragmaStatement("functions", PragmaFunctionsQuery));
	set.AddFunction(PragmaFunction::PragmaCall("import_database", PragmaImportDatabase,
	                                           FunctionSignature().AddPositionalOnly("path", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaCall("copy_database", PragmaCopyDatabase,
	                                           FunctionSignature()
	                                               .AddPositionalOnly("from_database", LogicalType::VARCHAR)
	                                               .AddPositionalOnly("to_database", LogicalType::VARCHAR)));
	set.AddFunction(PragmaFunction::PragmaStatement("user_agent", PragmaUserAgent));
}

} // namespace duckdb
