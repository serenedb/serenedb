#include "iresearch/parser/parser.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/function/table/range.hpp"
#include "iresearch/function/function_set.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/statement/multi_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static std::unique_ptr<SubqueryRef> ParseSubquery(const std::string &query, ClientContext &context, std::string_view err_msg) {
	Parser parser(context);
	parser.ParseQuery(query);
	if (parser.statements.size() != 1) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(err_msg));
	}

	auto &stmt = parser.statements[0];

	if (stmt->type == StatementType::SELECT_STATEMENT) {
		// Regular SELECT statement
		auto select_stmt = irs::utils::downCast<SelectStatement>(std::move(stmt));
		return std::make_unique<SubqueryRef>(std::move(select_stmt));
	} else if (stmt->type == StatementType::MULTI_STATEMENT) {
		// MultiStatement (e.g., from PIVOT statements that create enum types)
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("PIVOT statements without explicit IN clauses are not supported in query() function. "
		                        "Please specify the pivot values explicitly, e.g.: PIVOT ... ON col IN (val1, val2, ...)"));
	} else {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(err_msg));
	}
}

//! Whether the argument is a file path or URL rather than a (qualified) table name: a path separator outside of quotes
static bool IsFilePath(const std::string &input) {
	bool quoted = false;
	for (auto c : input) {
		if (c == '"') {
			quoted = !quoted;
		} else if (!quoted && (c == '/' || c == '\\')) {
			return true;
		}
	}
	return false;
}

//! Renders the argument as a table reference: file paths are passed as string literals, like FROM 'file.parquet'
static std::string TableReference(const std::string &input) {
	if (IsFilePath(input)) {
		return SQLString::ToString(input);
	}
	return QualifiedName::Parse(input).ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA);
}

static std::string UnionTablesQuery(TableFunctionBindInput &input) {
	for (auto &input_val : input.inputs) {
		if (input_val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED), ERR_MSG("Cannot use NULL as function argument"));
		}
	}
	const std::string_view by_name =
	    (input.inputs.size() == 2 &&
	     (input.inputs[1].type().id() == LogicalTypeId::BOOLEAN && input.inputs[1].GetValue<bool>()))
	        ? "BY NAME "
	        : ""; // 'by_name' variable defaults to false
	if (input.inputs[0].type().id() == LogicalTypeId::VARCHAR) {
		return absl::StrCat("FROM ", TableReference(input.inputs[0].ToString()));
	}
	if (input.inputs[0].type() != LogicalType::LIST(LogicalType::VARCHAR)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
		                ERR_MSG("Expected a table or a list with tables as input"));
	}
	const auto &children = ListValue::GetChildren(input.inputs[0]);
	if (children.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE), ERR_MSG("Input list is empty"));
	}
	return absl::StrCat("FROM ",
	                    absl::StrJoin(children, absl::StrCat(" UNION ALL ", by_name, "FROM "),
	                                  [](std::string *out, const Value &child) {
		                                  absl::StrAppend(out, TableReference(child.ToString()));
	                                  }));
}

static std::unique_ptr<TableRef> QueryBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto query = input.inputs[0].ToString();
	auto subquery_ref = ParseSubquery(query, context, "Expected a single SELECT statement");
	return std::move(subquery_ref);
}

static std::unique_ptr<TableRef> TableBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto query = UnionTablesQuery(input);
	auto subquery_ref = ParseSubquery(query, context, "Expected a table or a list with tables as input");
	return std::move(subquery_ref);
}

void QueryTableFunction::RegisterFunction(BuiltinFunctions &set) {
	TableFunction query("query", FunctionSignature().AddPositionalOnly("query", LogicalType::VARCHAR), nullptr,
	                    nullptr);
	query.bind_replace = QueryBindReplace;
	set.AddFunction(query);

	TableFunctionSet query_table("query_table");
	TableFunction query_table_function(FunctionSignature().AddPositionalOnly("table_name", LogicalType::VARCHAR),
	                                   nullptr, nullptr);
	query_table_function.bind_replace = TableBindReplace;
	query_table.AddFunction(query_table_function);

	query_table_function.GetSignature() =
	    FunctionSignature().AddPositionalOnly("table_names", LogicalType::LIST(LogicalType::VARCHAR));
	query_table.AddFunction(query_table_function);
	// add by_name option, for a single table name as well as for a list of them
	query_table_function.GetSignature().AddPositionalOnly("by_name", LogicalType::BOOLEAN);
	query_table.AddFunction(query_table_function);
	query_table_function.GetSignature() = FunctionSignature()
	                                          .AddPositionalOnly("table_name", LogicalType::VARCHAR)
	                                          .AddPositionalOnly("by_name", LogicalType::BOOLEAN);
	query_table.AddFunction(query_table_function);
	set.AddFunction(query_table);
}

} // namespace duckdb
