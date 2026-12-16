#include "iresearch/planner/expression_binder/group_binder.hpp"

#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression_binder/select_bind_state.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/common/string_util.hpp"

#include <absl/strings/str_cat.h>

namespace duckdb {

GroupBinder::GroupBinder(Binder &binder, ClientContext &context, BoundSelectNode &node, SelectBindState &bind_state)
    : ExpressionBinder(binder, context), node(node), bind_state(bind_state) {
}

BindResult GroupBinder::BindExpression(std::unique_ptr<ParsedExpression> &expr_ptr, idx_t depth, bool root_expression) {
	auto &expr = *expr_ptr;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::DEFAULT:
		return BindUnsupportedExpression(expr, depth, ERRCODE_SYNTAX_ERROR,
		                                 "GROUP BY clause cannot contain DEFAULT clause");
	case ExpressionClass::WINDOW:
		return BindUnsupportedExpression(expr, depth, ERRCODE_WINDOWING_ERROR,
		                                 "GROUP BY clause cannot contain window functions!");
	default:
		return ExpressionBinder::BindExpression(expr_ptr, depth, root_expression);
	}
}

std::string GroupBinder::UnsupportedAggregateMessage() {
	return "GROUP BY clause cannot contain aggregates!";
}

void GroupBinder::ThrowIfUnnestInLambda(const ColumnBinding &column_binding) {
	for (auto &node_pair : node.unnests.GroupBy()) {
		auto &unnest_node = node_pair.second;
		if (unnest_node.index == column_binding.table_index &&
		    column_binding.column_index < unnest_node.expressions.size()) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
			                ERR_MSG("UNNEST in lambda expressions is not supported"));
		}
	}
}

void GroupBinder::ReplaceSelectRef(SelectNode &node, SelectBindState &bind_state, ProjectionIndex group_index,
                                   std::unique_ptr<ParsedExpression> &expr_ptr) {
	auto &expr = *expr_ptr;
	idx_t select_list_idx;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::COLUMN_REF: {
		// root is a column - check if it refers to an alias in the select list
		auto &colref = expr.Cast<ColumnRefExpression>();
		if (!IsPotentialAlias(colref)) {
			return;
		}
		auto &alias_name = colref.GetColumnName();
		auto entry = bind_state.alias_map.find(alias_name);
		if (entry == bind_state.alias_map.end()) {
			// no matching alias found
			return;
		}
		select_list_idx = entry->second;
		bind_state.group_alias_map[alias_name] = group_index;
		break;
	}
	case ExpressionClass::CONSTANT: {
		// root is a constant
		auto &constant = expr.Cast<ConstantExpression>();
		int64_t index;
		if (!constant.GetLiteral().TryGetInt64(index)) {
			// non-integral expression, we just leave the constant here.
			return;
		}
		// INTEGER constant: we use the integer as an index into the select list (e.g. GROUP BY 1)
		select_list_idx = (idx_t)index - 1;
		break;
	}
	case ExpressionClass::PARAMETER:
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED), ERR_MSG("Parameter not supported in GROUP BY clause"));
	default:
		return;
	}
	// this group entry directly refers to a select list expression
	// we need to switch them around - the select list expression needs to become a group
	// it will then instead refer to the group entry

	if (select_list_idx >= node.select_list.size()) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
		                ERR_MSG("GROUP BY term out of range - should be between 1 and ", node.select_list.size()),
		                CURSOR_POS(expr.GetQueryLocation()));
	}
	// check if we already have a reference to this group
	if (!bind_state.used_group_aliases.insert(select_list_idx).second) {
		// the alias has already been bound to before!
		// this happens if we group on the same alias twice
		// e.g. GROUP BY k, k or GROUP BY 1, 1
		// in this case, we can just replace the grouping with a constant since the second grouping has no effect
		// (the constant grouping will be optimized out later)
		expr_ptr = ConstantExpression::Integer(42);
		return;
	}
	// move the expression that this refers to into the group expression
	expr_ptr = std::move(node.select_list[select_list_idx]);
	// now replace the original expression in the select list with a reference to this group
	Identifier alias(absl::StrCat(select_list_idx));
	bind_state.group_alias_map[alias] = group_index;
	node.select_list[select_list_idx] = std::make_unique<ColumnRefExpression>(std::move(alias));
}

bool GroupBinder::TryResolveAliasReference(ColumnRefExpression &colref, idx_t depth, bool root_expression,
                                           BindResult &result, std::unique_ptr<ParsedExpression> &expr_ptr) {
	// try to resolve alias references in GROUP
	// failed to bind the column and the node is the root expression with depth = 0
	// check if refers to an alias in the select clause

	auto &alias_name = colref.GetColumnName();
	auto entry = bind_state.alias_map.find(alias_name);
	if (entry == bind_state.alias_map.end()) {
		// no matching alias found
		return false;
	}
	result = BindResult(ERROR_DATA(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
	                               ERR_MSG("Alias with name ", SQLQuotedIdentifier::ToString(alias_name),
	                                       " exists, but aliases cannot be used as part of an expression in the GROUP BY"),
	                               CURSOR_POS(colref.GetQueryLocation())));
	return true;
}

} // namespace duckdb
