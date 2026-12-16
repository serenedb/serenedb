#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/statement/external_resource_statement.hpp"
#include "iresearch/parser/statement/select_statement.hpp"
#include "iresearch/parser/tableref/table_function_ref.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/table_function_binder.hpp"
#include "iresearch/planner/operator/logical_external_resource.hpp"

namespace duckdb {

Value Binder::BindExternalResourceValue(std::unique_ptr<ParsedExpression> &expr) {
	TableFunctionBinder binder(*this, context, "External resource", "External resource parameter");
	auto bound = binder.Bind(expr);
	return ExpressionExecutor::EvaluateScalar(context, *bound);
}

void Binder::BindExternalResourceParams(case_insensitive_map_t<std::unique_ptr<ParsedExpression>> &parsed_params,
                                        irs::containers::NodeHashMap<std::string, Value> &params) {
	for (auto &entry : parsed_params) {
		params[entry.first] = BindExternalResourceValue(entry.second);
	}
}

BoundStatement Binder::Bind(ExternalResourceStatement &stmt) {
	Check<StatementRule::ExternalResource>(CheckAs()).Require();
	if (stmt.operation == ExternalResourceOperation::SHOW) {
		// SHOW [ALL] EXTERNAL RESOURCES desugars to `SELECT * FROM duckdb_external_resources(all := <all>)`.
		std::vector<std::unique_ptr<ParsedExpression>> children;
		if (stmt.all) {
			auto all_expr = ConstantExpression::Boolean(true);
			all_expr->SetAlias("discover");
			children.push_back(std::move(all_expr));
		}
		auto table_function = std::make_unique<TableFunctionRef>();
		table_function->function = std::make_unique<FunctionExpression>(
		    Identifier(DBConfig::GetConfig(context).SystemObjectName("external_resources")), std::move(children));

		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::make_unique<StarExpression>());
		select_node->from_table = std::move(table_function);
		SelectStatement select_statement;
		select_statement.node = std::move(select_node);

		auto show_result = Bind(select_statement);
		GetStatementProperties().result_eagerness = ResultEagerness::FORCED;
		return show_result;
	}

	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	BoundExternalResource data;
	data.operation = stmt.operation;
	data.name = stmt.name.GetIdentifierName();

	// A durable resource is registered under its name, so every verb needs one.
	if (data.name.empty()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("EXTERNAL RESOURCE requires a name (AS <name>)"));
	}

	if (stmt.operation != ExternalResourceOperation::DESTROY) {
		// CREATE / REGISTER: the resource type is a string literal; only the create params need resolving.
		data.type = stmt.type;
		BindExternalResourceParams(stmt.options, data.params);
		if (stmt.operation == ExternalResourceOperation::REGISTER) {
			data.handle = BindExternalResourceValue(stmt.handle);
			if (data.handle.IsNull()) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				                ERR_MSG("REGISTER EXTERNAL RESOURCE: the handle must not be NULL"));
			}
		}
	}

	result.plan = std::make_unique<LogicalExternalResource>(std::move(data));

	auto &properties = GetStatementProperties();
	properties.result_eagerness = ResultEagerness::FORCED;
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

} // namespace duckdb
