#include "iresearch/parser/statement/set_statement.hpp"
#include "iresearch/execution/operator/helper/physical_set.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/setting_info.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/operator/logical_set.hpp"
#include "iresearch/planner/operator/logical_reset.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/parser/tableref/emptytableref.hpp"
#include "iresearch/parser/query_node/select_node.hpp"

namespace duckdb {

static void CheckSetAccess(ClientContext &context, const RoleAccess &role, const Identifier &name, SetScope scope,
                           const char *statement) {
	const auto check = [&](const SettingAccess &access, SetScope variable_scope) {
		if (!Settings::MayChange(role, access, variable_scope)) {
			PhysicalSet::WarnOutsideTransaction(context, scope, statement);
			Settings::CheckChange(role, name, access, variable_scope);
		}
	};
	if (auto option = DBConfig::GetOptionByName(name)) {
		check(option->access, PhysicalSet::GetSettingScope(*option, scope));
		return;
	}
	ExtensionOption extension_option;
	if (DBConfig::GetConfig(context).TryGetExtensionOption(name, extension_option)) {
		check(extension_option.access, PhysicalSet::GetSettingScope(extension_option, scope));
	}
}

BoundStatement Binder::Bind(SetVariableStatement &stmt) {
	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	// evaluate the scalar value
	Value value;
	std::unique_ptr<LogicalOperator> op;
	if (stmt.scope != SetScope::VARIABLE) {
		CheckSetAccess(context, CheckAs(), stmt.name, stmt.scope, "SET LOCAL");
		ConstantBinder default_binder(*this, context, "SET value", ERRCODE_SYNTAX_ERROR, ERRCODE_SYNTAX_ERROR);
		auto bound_value = default_binder.Bind(stmt.value);
		if (bound_value->HasParameter()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("SET statements cannot have parameters"));
		}
		value = ExpressionExecutor::EvaluateScalar(context, *bound_value, true);
	} else {
		auto select_node = std::make_unique<SelectNode>();
		select_node->select_list.push_back(std::move(stmt.value));
		select_node->from_table = std::make_unique<EmptyTableRef>();
		auto bound_select = Bind(*select_node);
		if (bound_select.types.size() > 1) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG("SET variable expected a single input"));
		}
		op = std::move(bound_select.plan);
	}
	result.plan = std::make_unique<LogicalSet>(stmt.name, std::move(value), stmt.scope);
	if (op) {
		result.plan->children.push_back(std::move(op));
	}
	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(ResetVariableStatement &stmt) {
	BoundStatement result;
	result.types = {LogicalType::BOOLEAN};
	result.names = {"Success"};

	if (stmt.scope != SetScope::VARIABLE && !stmt.name.empty()) {
		CheckSetAccess(context, CheckAs(), stmt.name, stmt.scope, "RESET LOCAL");
	}
	result.plan = std::make_unique<LogicalReset>(stmt.name, stmt.scope);

	auto &properties = GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	return result;
}

BoundStatement Binder::Bind(SetStatement &stmt) {
	switch (stmt.set_type) {
	case SetType::SET: {
		auto &set_stmt = stmt.Cast<SetVariableStatement>();
		return Bind(set_stmt);
	}
	case SetType::RESET: {
		auto &set_stmt = stmt.Cast<ResetVariableStatement>();
		return Bind(set_stmt);
	}
	default:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Type not implemented for SetType"));
	}
}

} // namespace duckdb
