#include "iresearch/planner/binder.hpp"
#include "iresearch/main/prepared_statement.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"
#include "iresearch/planner/planner.hpp"
#include "iresearch/planner/operator/logical_execute.hpp"
#include "iresearch/planner/expression_binder/constant_binder.hpp"
#include "iresearch/main/client_data.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/client_context_state.hpp"

#include <absl/strings/ascii.h>

namespace duckdb {

static bool OnlyPositionalParameters(const identifier_map_t<idx_t> &parameters) {
	for (auto &entry : parameters) {
		for (auto c : entry.first.GetIdentifierName()) {
			if (!absl::ascii_isdigit(c)) {
				return false;
			}
		}
	}
	return true;
}

static bool ResultTypesAreFixed(const PreparedStatementData &prepared,
                                const identifier_map_t<BoundParameterData> &values) {
	if (!prepared.properties.bound_all_parameters) {
		return false;
	}
	for (auto &entry : prepared.value_map) {
		auto value = values.find(entry.first);
		if (value != values.end() && value->second.GetValue().type() != entry.second->return_type) {
			return false;
		}
	}
	return true;
}

static void VerifyResultTypes(const ExecuteStatement &stmt, const PreparedStatementData &stored,
                              const PreparedStatementData &replanned,
                              const identifier_map_t<BoundParameterData> &values) {
	if (replanned.types != stored.types && !ClientContext::IsPreparedStatementHandle(stmt.name) &&
	    ResultTypesAreFixed(stored, values)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("cached plan must not change result type"));
	}
}

BoundStatement Binder::Bind(ExecuteStatement &stmt) {
	auto parameter_count = stmt.named_param_map.size();

	// bind the prepared statement
	auto &client_data = ClientData::Get(context);

	auto entry = client_data.prepared_statements.find(stmt.name);
	if (entry == client_data.prepared_statements.end()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PSTATEMENT),
		                ERR_MSG("prepared statement \"", stmt.name.GetIdentifierName(), "\" does not exist"));
	}

	// check if we need to rebind the prepared statement
	// this happens if the catalog changes, since in this case e.g. tables we relied on may have been deleted
	auto prepared = entry->second->plan;
	auto &named_param_map = prepared->unbound_statement->named_param_map;
	const auto provided = stmt.bound_values.empty() ? stmt.named_values.size() : stmt.bound_values.size();
	if (provided != named_param_map.size() && OnlyPositionalParameters(named_param_map)) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR),
		                ERR_MSG("wrong number of parameters for prepared statement \"", stmt.name.GetIdentifierName(),
		                        "\""));
	}

	// values that were supplied pre-typed do not go through the literal binding below
	identifier_map_t<BoundParameterData> bind_values = stmt.bound_values;
	if (stmt.bound_values.empty()) {
		PreparedStatement::VerifyParameters(stmt.named_values, named_param_map, &context);
	} else {
		PreparedStatement::VerifyParameters(stmt.bound_values, named_param_map, &context);
	}

	auto &mapped_named_values = stmt.named_values;
	// bind any supplied parameters
	auto constant_binder = Binder::CreateBinder(context);
	for (auto &pair : mapped_named_values) {
		bool is_literal = pair.second->GetExpressionType() == ExpressionType::VALUE_CONSTANT;

		ConstantBinder cbinder(*constant_binder, context, "EXECUTE statement", ERRCODE_UNDEFINED_COLUMN);
		auto bound_expr = cbinder.Bind(pair.second);
		BoundParameterData parameter_data;
		if (is_literal) {
			auto &constant = bound_expr->Cast<BoundConstantExpression>();
			LogicalType return_type;
			if (constant.GetReturnType() == LogicalTypeId::VARCHAR &&
			    StringType::GetCollation(constant.GetReturnType()).empty()) {
				return_type = LogicalTypeId::STRING_LITERAL;
			} else if (constant.GetReturnType().IsIntegral()) {
				return_type = LogicalType::INTEGER_LITERAL(constant.GetValue());
			} else {
				return_type = constant.GetValue().type();
			}
			parameter_data = BoundParameterData(constant.TakeValue(), std::move(return_type));
		} else {
			auto value = ExpressionExecutor::EvaluateScalar(context, *bound_expr, true);
			auto value_type = value.type();
			parameter_data = BoundParameterData(std::move(value), std::move(value_type));
		}
		bind_values[pair.first] = std::move(parameter_data);
	}
	for (auto &hint : prepared->parameter_type_hints) {
		auto value = bind_values.find(hint.first);
		if (value == bind_values.end() || value->second.return_type == hint.second) {
			continue;
		}
		auto cast = BoundCastExpression::AddCastToType(
		    *this, std::make_unique<BoundConstantExpression>(value->second.GetValue()), hint.second);
		value->second = BoundParameterData(ExpressionExecutor::EvaluateScalar(context, *cast), hint.second);
	}
	prepared->PopulateMissingParameterValues(context, bind_values);
	std::unique_ptr<LogicalOperator> rebound_plan;

	RebindQueryInfo rebind = RebindQueryInfo::DO_NOT_REBIND;
	if (prepared->RequireRebind(context, bind_values)) {
		rebind = RebindQueryInfo::ATTEMPT_TO_REBIND;
	}
	for (auto &state : context.registered_state->States()) {
		BindPreparedStatementCallbackInfo info {*prepared, bind_values};
		auto new_rebind = state->OnRebindPreparedStatement(context, info, rebind);
		if (new_rebind == RebindQueryInfo::ATTEMPT_TO_REBIND) {
			rebind = RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
	}
	bool replaces_plan = false;
	if (rebind != RebindQueryInfo::ATTEMPT_TO_REBIND && !prepared->IsCurrent(context)) {
		Planner generic_planner(context);
		generic_planner.parameter_type_hints = prepared->parameter_type_hints;
		auto replanned = generic_planner.PrepareSQLStatement(prepared->unbound_statement->Copy());
		if (replanned->properties.bound_all_parameters) {
			VerifyResultTypes(stmt, *entry->second->plan, *replanned, bind_values);
			replanned->parameter_type_hints = prepared->parameter_type_hints;
			prepared = std::move(replanned);
			rebound_plan = std::move(generic_planner.plan);
			replaces_plan = true;
			global_binder_state->bound_tables = generic_planner.binder->global_binder_state->bound_tables;
		} else {
			rebind = RebindQueryInfo::ATTEMPT_TO_REBIND;
		}
	}
	if (rebind == RebindQueryInfo::ATTEMPT_TO_REBIND) {
		auto &stored = *entry->second->plan;
		Planner prepared_planner(context);
		prepared_planner.parameter_data = bind_values;
		prepared_planner.parameter_type_hints = stored.parameter_type_hints;
		prepared = prepared_planner.PrepareSQLStatement(stored.unbound_statement->Copy());
		rebound_plan = std::move(prepared_planner.plan);
		auto planned_by = prepared_planner.binder;
		if (prepared->types != stored.types && ResultTypesAreFixed(stored, bind_values)) {
			Planner generic_planner(context);
			generic_planner.parameter_type_hints = stored.parameter_type_hints;
			auto generic = generic_planner.PrepareSQLStatement(stored.unbound_statement->Copy());
			if (generic->properties.bound_all_parameters) {
				prepared = std::move(generic);
				rebound_plan = std::move(generic_planner.plan);
				planned_by = generic_planner.binder;
			}
		}
		VerifyResultTypes(stmt, stored, *prepared, bind_values);
		prepared->parameter_type_hints = stored.parameter_type_hints;
		D_ASSERT(prepared->properties.bound_all_parameters);
		global_binder_state->bound_tables = planned_by->global_binder_state->bound_tables;
	}
	// copy the properties of the prepared statement into the planner
	auto &properties = GetStatementProperties();
	properties = prepared->properties;
	properties.parameter_count = parameter_count;
	properties.executes_prepared_statement = true;

	BoundStatement result;
	result.names = prepared->names;
	result.types = prepared->types;

	prepared->Bind(context, bind_values);
	auto execute_plan = std::make_unique<LogicalExecute>(std::move(prepared));
	execute_plan->statement = entry->second;
	execute_plan->custom_plan = rebound_plan != nullptr;
	execute_plan->replaces_plan = replaces_plan;
	if (rebound_plan) {
		execute_plan->children.push_back(std::move(rebound_plan));
	}
	result.plan = std::move(execute_plan);
	return result;
}

} // namespace duckdb
