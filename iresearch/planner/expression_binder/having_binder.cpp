#include "iresearch/planner/expression_binder/having_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/window_expression.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/planner/column_qualifier.hpp"
#include "iresearch/common/sql_identifier.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

HavingBinder::HavingBinder(Binder &binder, ClientContext &context, BoundSelectNode &node,
                           AggregateHandling aggregate_handling)
    : BaseSelectBinder(binder, context, node), column_alias_binder(node.bind_state),
      aggregate_handling(aggregate_handling) {
	target_type = LogicalType(LogicalTypeId::BOOLEAN);
}

BindResult HavingBinder::BindLambdaReference(LambdaRefExpression &expr, idx_t depth) {
	D_ASSERT(lambda_bindings && expr.LambdaIndex() < lambda_bindings->size());
	auto &lambda_ref = expr.Cast<LambdaRefExpression>();
	return (*lambda_bindings)[expr.LambdaIndex()].Bind(lambda_ref, depth);
}

BindResult HavingBinder::BindColumnRef(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	// Keep the original column name to return a meaningful error message.
	auto col_ref = expr_ptr->Cast<ColumnRefExpression>();
	const auto &column_name = col_ref.GetColumnName();

	auto &names = col_ref.ColumnNames();
	if (binder.macro_binding && col_ref.IsQualified() && names[names.size() - 2] == binder.macro_binding->GetAlias()) {
		return ExpressionBinder::BindExpression(expr_ptr, depth);
	}
	if (!col_ref.IsQualified()) {
		// Try binding as a lambda parameter.
		auto lambda_ref = LambdaRefExpression::FindMatchingBinding(lambda_bindings, col_ref.GetColumnName());
		if (lambda_ref) {
			return BindLambdaReference(lambda_ref->Cast<LambdaRefExpression>(), depth);
		}
		// column was not found - check if it is a SQL value function
		auto value_function = GetSQLValueFunction(col_ref.GetColumnName());
		if (value_function) {
			return BindExpression(value_function, depth);
		}
	}

	// Bind the alias.
	BindResult alias_result;
	auto found_alias = column_alias_binder.BindAlias(*this, expr_ptr, depth, root_expression, alias_result);
	if (found_alias) {
		if (depth > 0) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("Having clause cannot reference alias ", SQLQuotedIdentifier::ToString(column_name),
			                        " in correlated subquery"));
		}
		return alias_result;
	}

	if (aggregate_handling != AggregateHandling::FORCE_AGGREGATES) {
		// the name is not a group of this query, but it may belong to an enclosing one
		ErrorData local_error(SQL_ERROR_DATA(
		    ERR_CODE(ERRCODE_GROUPING_ERROR),
		    ERR_MSG("column ", SQLQuotedIdentifier::ToString(column_name),
		            " must appear in the GROUP BY clause or be used in an aggregate function")));
		return BindInEnclosingScope(expr_ptr->Cast<ColumnRefExpression>(), depth, expr_ptr, std::move(local_error));
	}

	if (depth > 0) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
		                ERR_MSG("Having clause cannot reference column ", SQLQuotedIdentifier::ToString(column_name),
		                        " in correlated subquery and group by all"));
	}

	auto expr = duckdb::BaseSelectBinder::BindColumnRef(expr_ptr, depth, root_expression);
	if (expr.HasError()) {
		return expr;
	}

	// Return a GROUP BY column reference expression.
	auto return_type = expr.expression->GetReturnType();
	auto group_idx = ColumnBinding::PushExpression(node.groups.group_expressions, std::move(expr.expression));
	auto column_binding = ColumnBinding(node.group_index, group_idx);
	auto group_ref = std::make_unique<BoundColumnRefExpression>(return_type, column_binding);
	return BindResult(std::move(group_ref));
}

BindResult HavingBinder::BindWindowExpression(WindowExpression &expr, idx_t depth) {
	THROW_SQL_ERROR(ERR_CODE(ERRCODE_WINDOWING_ERROR), ERR_MSG("HAVING clause cannot contain window functions!"),
	                CURSOR_POS(expr.GetQueryLocation()));
}

std::unique_ptr<ColumnQualifier> HavingBinder::CreateColumnQualifier() {
	return std::make_unique<ColumnQualifier>(binder, lambda_bindings, nullptr, *this);
}

void ExpressionBinder::QualifyColumnNames(HavingBinder &having_binder, std::unique_ptr<ParsedExpression> &expr) {
	ColumnQualifier qualifier(having_binder.binder, having_binder.lambda_bindings, nullptr, having_binder);
	qualifier.report_errors = false;
	std::vector<identifier_set_t> lambda_params;
	qualifier.QualifyColumnNames(expr, lambda_params);
}

bool HavingBinder::ClaimsAlias(ColumnRefExpression &colref) {
	return column_alias_binder.DoesColumnAliasExist(colref);
}

} // namespace duckdb
