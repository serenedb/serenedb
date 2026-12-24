#include "iresearch/planner/expression_binder/column_alias_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"

namespace duckdb {

ColumnAliasBinder::ColumnAliasBinder(SelectBindState &bind_state) : bind_state(bind_state), visited_select_indexes() {
}

std::unique_ptr<ParsedExpression> ColumnAliasBinder::ResolveAlias(Binder &binder, ColumnRefExpression &colref) {
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return nullptr;
	}
	const auto item = bind_state.FindAlias(binder, colref.ColumnNames().back());
	return item.IsValid() ? bind_state.BindAlias(item.GetIndex()) : nullptr;
}

bool ColumnAliasBinder::BindAlias(ExpressionBinder &enclosing_binder, std::unique_ptr<ParsedExpression> &expr_ptr,
                                  idx_t depth, bool root_expression, BindResult &result) {
	D_ASSERT(expr_ptr->GetExpressionClass() == ExpressionClass::COLUMN_REF);
	auto &expr = expr_ptr->Cast<ColumnRefExpression>();

	if (!ExpressionBinder::IsPotentialAlias(expr)) {
		return false;
	}

	const auto item = bind_state.FindAlias(enclosing_binder.GetBinder(), expr.ColumnNames().back());
	// self-referential alias cannot be resolved
	if (!item.IsValid() || !visited_select_indexes.insert(item.GetIndex()).second) {
		return false;
	}

	// We found an alias, so we copy the alias expression into this expression.
	auto original_expr = bind_state.BindAlias(item.GetIndex());
	enclosing_binder.ShareAliasReferences(original_expr, bind_state);
	expr_ptr = std::move(original_expr);

	result = enclosing_binder.BindExpression(expr_ptr, depth, root_expression);
	visited_select_indexes.erase(item.GetIndex());
	return true;
}

bool ColumnAliasBinder::DoesColumnAliasExist(const ColumnRefExpression &colref) {
	if (!ExpressionBinder::IsPotentialAlias(colref)) {
		return false;
	}
	return bind_state.alias_map.find(colref.ColumnNames().back()) != bind_state.alias_map.end();
}

} // namespace duckdb
