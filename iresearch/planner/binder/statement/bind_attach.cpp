#include "iresearch/planner/binder.hpp"
#include "iresearch/parser/statement/attach_statement.hpp"
#include "iresearch/parser/parsed_data/external_resource_options.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/operator/logical_attach.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/execution/expression_executor.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

void Binder::BindExternalResource(ExternalResourceOptions &external_resource) {
	// Reference form (`EXTERNAL RESOURCE <name>`): the resource already exists — the physical operator
	// looks it up in the manager at execution. Nothing to resolve here.
	if (!external_resource.reference_name.empty()) {
		return;
	}

	// Create form (`NEW TEMPORARY EXTERNAL RESOURCE '<type>' (opts)`): the type is a string literal set by the
	// parser, so only the create params need resolving.
	BindExternalResourceParams(external_resource.parsed_params, external_resource.params);
	external_resource.parsed_params.clear();
}

BoundStatement Binder::Bind(AttachStatement &stmt) {
	Check<StatementRule::Attach>(CheckAs()).Require();
	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	// resolve the path expression if set by the parser
	if (stmt.info->parsed_path) {
		TableFunctionBinder path_binder(*this, context, "Attach", "Attach path");
		auto bound_path = path_binder.Bind(stmt.info->parsed_path);
		auto path_val = ExpressionExecutor::EvaluateScalar(context, *bound_path);
		if (path_val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
			                ERR_MSG("ATTACH path expression must not evaluate to NULL"));
		}
		stmt.info->path = path_val.ToString();
		stmt.info->parsed_path.reset();
	}

	// bind the options
	TableFunctionBinder option_binder(*this, context, "Attach", "Attach parameter", true);
	irs::containers::NodeHashMap<std::string, Value> kv_options;
	for (auto &entry : stmt.info->parsed_options) {
		auto bound_expr = option_binder.Bind(entry.second);
		auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr);
		if (val.IsNull()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
			                ERR_MSG("NULL is not supported as a valid option for ATTACH option \"", entry.first, "\""));
		}
		stmt.info->options[entry.first] = std::move(val);
	}
	stmt.info->parsed_options.clear();

	// Bind the external resource clause (ATTACH/CONNECT TO EXTERNAL RESOURCE ...): resolve the type + create params.
	if (stmt.info->external_resource) {
		BindExternalResource(*stmt.info->external_resource);
	}

	result.plan = std::make_unique<LogicalAttach>(std::move(stmt.info));

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
