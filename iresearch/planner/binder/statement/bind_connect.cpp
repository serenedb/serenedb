#include "iresearch/parser/statement/connect_statement.hpp"
#include "iresearch/parser/statement/disconnect_statement.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_connect.hpp"
#include "iresearch/planner/operator/logical_disconnect.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/execution/expression_executor.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

BoundStatement Binder::Bind(ConnectStatement &stmt) {
	Check<StatementRule::Connect>(CheckAs()).Require();
	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	// Bind the connection-string options (if any) and fold them into the bound options map.
	// NOTE: mirrors the option binding in bind_attach; candidate for a shared Binder helper.
	if (!stmt.info->parsed_options.empty()) {
		TableFunctionBinder option_binder(*this, context, "Connect", "Connect parameter");
		for (auto &entry : stmt.info->parsed_options) {
			auto bound_expr = option_binder.Bind(entry.second);
			auto val = ExpressionExecutor::EvaluateScalar(context, *bound_expr);
			if (val.IsNull()) {
				THROW_SQL_ERROR(
				    ERR_CODE(ERRCODE_SYNTAX_ERROR),
				    ERR_MSG("NULL is not supported as a valid option for CONNECT option \"", entry.first, "\""));
			}
			stmt.info->options[entry.first] = std::move(val);
		}
		stmt.info->parsed_options.clear();
	}

	// Bind the external resource clause (ATTACH/CONNECT TO EXTERNAL RESOURCE ...): resolve the type + create params.
	if (stmt.info->external_resource) {
		BindExternalResource(*stmt.info->external_resource);
	}

	result.plan = std::make_unique<LogicalConnect>(std::move(stmt.info));

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(DisconnectStatement &stmt) {
	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	result.plan = std::make_unique<LogicalDisconnect>(std::move(stmt.info));

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
