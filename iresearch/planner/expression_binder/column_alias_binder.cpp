#include "iresearch/planner/expression_binder/column_alias_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"

namespace duckdb {

ColumnAliasBinder::ColumnAliasBinder(SelectBindState &bind_state) : bind_state(bind_state), visited_select_indexes() {
}

bool ColumnAliasBinder::BindAlias(ExpressionBinder &enclosing_binder, std::unique_ptr<ParsedExpression> &expr_ptr,
                                  idx_t depth, bool root_expression, BindResult &result) {
	D_ASSERT(expr_ptr->GetExpressionClass() == ExpressionClass::COLUMN_REF);
	// We try to find the alias in the alias_map and return false, if no alias exists.
	const auto alias = bind_state.FindAlias(expr_ptr->Cast<ColumnRefExpression>(), NameCase::Any);
	if (!alias.IsValid()) {
		return false;
	}
	const auto index = alias.GetIndex();
	if (!visited_select_indexes.insert(index).second) {
		// self-referential alias cannot be resolved
		return false;
	}

	// We found an alias, so we copy the alias expression into this expression.
	auto original_expr = bind_state.BindAlias(index);
	enclosing_binder.ShareAliasReferences(original_expr, bind_state);
	expr_ptr = std::move(original_expr);

	result = enclosing_binder.BindExpression(expr_ptr, depth, root_expression);
	visited_select_indexes.erase(index);
	return true;
}

bool ColumnAliasBinder::DoesColumnAliasExist(const ColumnRefExpression &colref, NameCase rule) const {
	return bind_state.FindAlias(colref, rule).IsValid();
}

} // namespace duckdb
