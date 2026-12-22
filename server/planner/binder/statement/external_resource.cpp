#include "server/execution/expression/executor.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/parser/expression/star.hpp"
#include "server/parser/query_node/select.hpp"
#include "server/parser/statement/external_resource.hpp"
#include "server/parser/statement/select.hpp"
#include "server/parser/tableref/table_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression_binder/table_function.hpp"
#include "server/planner/operator/external_resource.hpp"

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
		table_function->function =
		    std::make_unique<FunctionExpression>(Identifier("sdb_external_resources"), std::move(children));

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
		throw BinderException("EXTERNAL RESOURCE requires a name (AS <name>)");
	}

	if (stmt.operation != ExternalResourceOperation::DESTROY) {
		// CREATE / REGISTER: the resource type is a string literal; only the create params need resolving.
		data.type = stmt.type;
		BindExternalResourceParams(stmt.options, data.params);
		if (stmt.operation == ExternalResourceOperation::REGISTER) {
			data.handle = BindExternalResourceValue(stmt.handle);
			if (data.handle.IsNull()) {
				throw BinderException("REGISTER EXTERNAL RESOURCE: the handle must not be NULL");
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
