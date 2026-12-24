#include "iresearch/optimizer/rule/invoke_inlining.hpp"
#include "iresearch/parser/tableref/joinref.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"
#include "iresearch/parser/tableref/subqueryref.hpp"
#include "iresearch/parser/query_node/select_node.hpp"
#include "iresearch/parser/result_modifier.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/expression_binder/where_binder.hpp"
#include "iresearch/planner/tableref/bound_joinref.hpp"
#include "iresearch/parser/expression/comparison_expression.hpp"
#include "iresearch/parser/expression/columnref_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/parser/expression/conjunction_expression.hpp"
#include "iresearch/parser/expression/operator_expression.hpp"
#include "iresearch/parser/expression/star_expression.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/planner/expression_binder/lateral_binder.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/planner/expression/bound_conjunction_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

static std::unique_ptr<Expression> BindColumn(Binder &binder, ClientContext &context, const UsingColumn &column) {
	std::unique_ptr<ParsedExpression> expr = std::make_unique<ColumnRefExpression>(column.name, column.binding);
	ExpressionBinder expr_binder(binder, context);
	return expr_binder.Bind(expr);
}

//! Build the bound comparison of a USING/NATURAL column. Each side is bound against its own binder,
//! which is why the condition is built bound rather than as a parsed expression.
static std::unique_ptr<Expression> AddCondition(ClientContext &context, Binder &left_binder, Binder &right_binder,
                                           const UsingColumn &left_column, const UsingColumn &right_column,
                                           ExpressionType type) {
	ExpressionBinder expr_binder(left_binder, context);
	auto left = BindColumn(left_binder, context, left_column);
	auto right = BindColumn(right_binder, context, right_column);
	ErrorData error;
	auto condition = expr_binder.CreateBoundComparison(type, std::move(left), std::move(right), error);
	if (!condition) {
		error.Throw();
	}
	return condition;
}

bool Binder::TryFindBinding(const Identifier &using_column, const std::string &join_side, BindingAlias &result) {
	// for each using column, get the matching binding
	auto bindings = bind_context.GetMatchingBindings(using_column);
	if (bindings.empty()) {
		return false;
	}
	// find the join binding
	for (auto &binding : bindings) {
		if (result.IsSet()) {
			throw BinderException(absl::StrCat(
			    "Column name \"", using_column.GetIdentifierName(), "\" is ambiguous: it exists more than once on ",
			    join_side, " side of join.\nCandidates:",
			    absl::StrJoin(bindings, "", [&](std::string *out, const auto &binding_ref) {
				    auto &other_binding = binding_ref.get();
				    absl::StrAppend(out, "\n\t", other_binding.GetAlias().GetIdentifierName(), ".",
				                    other_binding.GetRegisteredColumnName(using_column).GetIdentifierName());
			    })));
		} else {
			result = binding.get().GetBindingAlias();
		}
	}
	return true;
}

BindingAlias Binder::FindBinding(const Identifier &using_column, const std::string &join_side) {
	BindingAlias result;
	if (!TryFindBinding(using_column, join_side, result)) {
		throw BinderException("Column %s does not exist on %s side of join!", using_column, join_side);
	}
	return result;
}

static void AddUsingBindings(UsingColumnSet &set, optional_ptr<UsingColumnSet> input_set,
                             const UsingColumn &input_column) {
	if (input_set) {
		for (auto &entry : input_set->columns) {
			set.columns.push_back(entry);
		}
	} else {
		set.columns.push_back(input_column);
	}
}

static void SetPrimaryBinding(UsingColumnSet &set, JoinType join_type, const UsingColumn &left_column,
                              const UsingColumn &right_column) {
	switch (join_type) {
	case JoinType::LEFT:
	case JoinType::INNER:
	case JoinType::SEMI:
	case JoinType::ANTI:
		set.primary = left_column;
		break;
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		set.primary = right_column;
		break;
	default:
		break;
	}
}

UsingColumn Binder::RetrieveUsingBinding(Binder &current_binder, optional_ptr<UsingColumnSet> current_set,
                                         const Identifier &using_column, const std::string &join_side) {
	if (!current_set) {
		return {current_binder.FindBinding(using_column, join_side),
		        current_binder.bind_context.GetRegisteredColumnName(using_column)};
	}
	if (!current_set->primary.binding.IsSet()) {
		return {BindingAlias(), using_column};
	}
	return current_set->primary;
}

static std::vector<Identifier> RemoveDuplicateUsingColumns(const std::vector<Identifier> &using_columns,
                                                           BindContext &left, BindContext &right) {
	std::vector<Identifier> result;
	identifier_set_t left_columns(0, IdentifierHashFunction(true), IdentifierEquality(true));
	identifier_set_t right_columns(0, IdentifierHashFunction(true), IdentifierEquality(true));
	for (auto &using_column : using_columns) {
		const bool new_left = left_columns.insert(left.GetRegisteredColumnName(using_column)).second;
		const bool new_right = right_columns.insert(right.GetRegisteredColumnName(using_column)).second;
		if (new_left && new_right) {
			result.push_back(using_column);
		}
	}
	return result;
}

BoundStatement Binder::BindJoin(Binder &parent_binder, TableRef &ref) {
	unnamed_subquery_index = parent_binder.unnamed_subquery_index;
	auto result = Bind(ref);
	parent_binder.unnamed_subquery_index = unnamed_subquery_index;
	return result;
}

//! The name under which the target of a NEAREST BY join remains visible to the outer query
static Identifier GetNearestTargetAlias(const TableRef &target) {
	if (!target.alias.empty()) {
		return target.alias;
	}
	if (target.type == TableReferenceType::BASE_TABLE) {
		return target.Cast<BaseTableRef>().Table();
	}
	return Identifier();
}

BoundStatement Binder::BindNearestJoin(JoinRef &ref) {
	// NEAREST BY is sugar for a lateral join against the top-k rows of the target:
	//   <left> JOIN (SELECT * FROM <target> WHERE <ranking> IS NOT NULL
	//                ORDER BY <ranking> LIMIT <k>) <target_alias> ON TRUE
	auto select_node = std::make_unique<SelectNode>();
	select_node->select_list.push_back(std::make_unique<StarExpression>());
	auto target_alias = GetNearestTargetAlias(*ref.right);
	select_node->from_table = std::move(ref.right);

	// Drop candidates whose ranking expression is NULL (they never rank)
	select_node->where_clause =
	    std::make_unique<OperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, ref.ranking_expression->Copy());

	auto order_modifier = std::make_unique<OrderModifier>();
	order_modifier->orders.emplace_back(ref.nearest_order_type, OrderByNullType::ORDER_DEFAULT,
	                                    std::move(ref.ranking_expression));
	select_node->modifiers.push_back(std::move(order_modifier));

	auto limit_modifier = std::make_unique<LimitModifier>();
	limit_modifier->limit = ConstantExpression::Integer(NumericCast<int64_t>(ref.nearest_count));
	select_node->modifiers.push_back(std::move(limit_modifier));

	auto select_statement = std::make_unique<SelectStatement>();
	select_statement->node = std::move(select_node);

	auto lateral_join = std::make_unique<JoinRef>(JoinRefType::REGULAR);
	lateral_join->type = ref.type;
	lateral_join->left = std::move(ref.left);
	lateral_join->right = std::make_unique<SubqueryRef>(std::move(select_statement), std::move(target_alias));
	lateral_join->condition = ConstantExpression::Boolean(true);
	lateral_join->query_location = ref.query_location;
	return Bind(*lateral_join);
}

BoundStatement Binder::Bind(JoinRef &ref) {
	if (ref.ref_type == JoinRefType::NEAREST) {
		return BindNearestJoin(ref);
	}
	auto result = std::make_unique<BoundJoinRef>(ref.ref_type);
	result->left_binder = Binder::CreateBinder(context, this);
	result->right_binder = Binder::CreateBinder(context, this);
	auto &left_binder = *result->left_binder;
	auto &right_binder = *result->right_binder;
	right_binder.allow_procedure_call = allow_procedure_call;

	result->type = ref.type;
	result->left = left_binder.BindJoin(*this, *ref.left);
	result->delim_flipped = ref.delim_flipped;

	{
		LateralBinder lateral_binder(left_binder, context);

		right_binder.BeginSubqueryBind(left_binder, lateral_binder);
		result->right = right_binder.BindJoin(*this, *ref.right);
		if (!ref.duplicate_eliminated_columns.empty()) {
			if (ref.delim_flipped) {
				// We gotta use the expression binder of the right side
				ExpressionBinder expr_binder(right_binder, context);
				for (auto &col : ref.duplicate_eliminated_columns) {
					result->duplicate_eliminated_columns.emplace_back(expr_binder.Bind(col));
				}
			} else {
				// We use the left side
				ExpressionBinder expr_binder(left_binder, context);
				for (auto &col : ref.duplicate_eliminated_columns) {
					result->duplicate_eliminated_columns.emplace_back(expr_binder.Bind(col));
				}
			}
		}
		right_binder.FinishSubqueryBind();
		bool is_lateral = false;
		// Store the correlated columns in the right binder in bound ref for planning of LATERALs
		// Ignore the correlated columns in the left binder, flattening handles those correlations
		result->correlated_columns = right_binder.correlated_columns;
		// Find correlations for the current join
		for (auto &cor_col : result->correlated_columns) {
			if (cor_col.depth == 1) {
				// Depth 1 indicates columns binding from the left indicating a lateral join
				is_lateral = true;
				break;
			}
		}
		result->lateral = is_lateral;
		if (result->lateral) {
			// lateral join: can only be an INNER or LEFT join
			if (result->type != JoinType::INNER && result->type != JoinType::LEFT) {
				throw BinderException("The combining JOIN type must be INNER or LEFT for a LATERAL reference");
			}
		}
	}

	std::vector<std::unique_ptr<Expression>> extra_conditions;
	std::vector<Identifier> extra_using_columns;
	switch (ref.ref_type) {
	case JoinRefType::NATURAL: {
		// natural join, figure out which column names are present in both sides of the join
		// first bind the left hand side and get a list of all the tables and column names
		// Use a vector to preserve left-table column order (PG convention)
		const IdentifierEquality same_name(true);
		identifier_set_t lhs_columns_seen(0, IdentifierHashFunction(true), same_name);
		std::vector<Identifier> lhs_columns;
		auto &lhs_binding_list = left_binder.bind_context.GetBindingsList();
		for (auto &binding : lhs_binding_list) {
			for (auto &column_name : binding->GetColumnNames()) {
				if (lhs_columns_seen.insert(column_name).second) {
					lhs_columns.push_back(column_name);
				}
			}
		}
		// now bind the rhs -- iterate in left-table column order
		for (auto &column_name : lhs_columns) {
			auto right_using_binding = right_binder.bind_context.GetUsingBinding(column_name);

			BindingAlias right_binding;
			// loop over the set of lhs columns, and figure out if there is a table in the rhs with the same name
			if (!right_using_binding) {
				if (!right_binder.TryFindBinding(column_name, "right", right_binding)) {
					// no match found for this column on the rhs: skip
					continue;
				}
			}
			auto &right_name = right_binder.bind_context.GetRegisteredColumnName(column_name);
			if (!same_name(right_name, column_name) && lhs_columns_seen.contains(right_name)) {
				continue;
			}
			extra_using_columns.push_back(column_name);
		}
		// no matching columns: PG treats NATURAL JOIN as cross join
		break;
	}
	case JoinRefType::REGULAR:
	case JoinRefType::ASOF:
		if (!ref.using_columns.empty()) {
			// USING columns
			D_ASSERT(!result->condition);
			extra_using_columns = ref.using_columns;
		}
		break;

	case JoinRefType::CROSS:
	case JoinRefType::POSITIONAL:
	case JoinRefType::DEPENDENT:
		break;
	case JoinRefType::NEAREST:
		throw InternalException("NEAREST BY should have been rewritten by BindNearestJoin");
	}
	extra_using_columns =
	    RemoveDuplicateUsingColumns(extra_using_columns, left_binder.bind_context, right_binder.bind_context);

	if (!extra_using_columns.empty()) {
		std::vector<optional_ptr<UsingColumnSet>> left_using_bindings;
		std::vector<optional_ptr<UsingColumnSet>> right_using_bindings;
		for (idx_t i = 0; i < extra_using_columns.size(); i++) {
			auto &using_column = extra_using_columns[i];
			// we check if there is ALREADY a using column of the same name in the left and right set
			// this can happen if we chain USING clauses
			// e.g. x JOIN y USING (c) JOIN z USING (c)
			auto left_using_binding = left_binder.bind_context.GetUsingBinding(using_column);
			auto right_using_binding = right_binder.bind_context.GetUsingBinding(using_column);
			if (!left_using_binding) {
				left_binder.bind_context.GetMatchingBinding(using_column);
			}
			if (!right_using_binding) {
				right_binder.bind_context.GetMatchingBinding(using_column);
			}
			left_using_bindings.push_back(left_using_binding);
			right_using_bindings.push_back(right_using_binding);
		}

		for (idx_t i = 0; i < extra_using_columns.size(); i++) {
			auto &using_column = extra_using_columns[i];

			auto set = std::make_unique<UsingColumnSet>();
			auto &left_using_binding = left_using_bindings[i];
			auto &right_using_binding = right_using_bindings[i];
			const auto left_column = RetrieveUsingBinding(left_binder, left_using_binding, using_column, "left");
			const auto right_column = RetrieveUsingBinding(right_binder, right_using_binding, using_column, "right");

			// Last column of ASOF JOIN ... USING is >=
			const auto type = (ref.ref_type == JoinRefType::ASOF && i == extra_using_columns.size() - 1)
			                      ? ExpressionType::COMPARE_GREATERTHANOREQUALTO
			                      : ExpressionType::COMPARE_EQUAL;

			extra_conditions.push_back(
			    AddCondition(context, left_binder, right_binder, left_column, right_column, type));

			AddUsingBindings(*set, left_using_binding, left_column);
			AddUsingBindings(*set, right_using_binding, right_column);
			SetPrimaryBinding(*set, result->type, left_column, right_column);
			bind_context.TransferUsingBinding(left_binder.bind_context, left_using_binding, *set);
			bind_context.TransferUsingBinding(right_binder.bind_context, right_using_binding, *set);
			AddUsingBindingSet(std::move(set));
		}
	}

	// a positional join pads the shorter side with NULLs
	const bool full_outer = result->type == JoinType::OUTER || ref.ref_type == JoinRefType::POSITIONAL;
	if (result->type == JoinType::LEFT || full_outer) {
		for (auto &binding : right_binder.bind_context.GetBindingsList()) {
			binding->SetNullExtended();
		}
	}
	if (result->type == JoinType::RIGHT || full_outer) {
		for (auto &binding : left_binder.bind_context.GetBindingsList()) {
			binding->SetNullExtended();
		}
	}
	auto right_bindings = right_binder.bind_context.GetBindingAliases();
	auto left_bindings = left_binder.bind_context.GetBindingAliases();
	bind_context.AddContext(std::move(left_binder.bind_context));
	if (ref.is_implicit) {
		// a comma in the FROM list: what follows is a new top-level FROM item, which `SELECT *` expands
		// on its own (see BindContext::BeginFromItem)
		bind_context.BeginFromItem();
	}
	bind_context.AddContext(std::move(right_binder.bind_context));
	if (ref.condition) {
		WhereBinder condition_binder(*this, context);
		result->condition = condition_binder.Bind(ref.condition);
		InvokeInliningRule::InlinePredicate(result->condition);
	}
	// AND the USING/NATURAL conditions onto the condition written in the query, in that order
	if (!extra_conditions.empty()) {
		if (result->condition) {
			extra_conditions.insert(extra_conditions.begin(), std::move(result->condition));
		}
		result->condition =
		    BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(extra_conditions));
	}
	if (!result->condition) {
		// NATURAL JOIN with no common columns -> cross join (condition = true)
		result->condition = std::make_unique<BoundConstantExpression>(Value::BOOLEAN(true));
	}

	// Update the correlated columns for the parent binder
	// For the left binder, depth >= 1 indicates correlations from the parent binder
	for (const auto &col : left_binder.correlated_columns) {
		if (col.depth >= 1) {
			AddCorrelatedColumn(col);
		}
	}
	// For the right binder, depth > 1 indicates correlations from the parent binder
	// (depth = 1 indicates correlations from the left side of the join)
	for (auto col : right_binder.correlated_columns) {
		if (col.depth > 1) {
			// Decrement the depth to account for the effect of the lateral binder
			col.depth--;
			AddCorrelatedColumn(col);
		}
	}

	if (result->type == JoinType::SEMI || result->type == JoinType::ANTI || result->type == JoinType::MARK) {
		bind_context.RemoveContext(right_bindings);
		if (result->type == JoinType::MARK) {
			auto mark_join_idx = GenerateTableIndex();
			bind_context.AddGenericBinding(mark_join_idx,
			                               Identifier(absl::StrCat("__internal_mark_join_ref", mark_join_idx.index)),
			                               {"__mark_join_marker"}, {LogicalType::BOOLEAN});
			result->mark_index = mark_join_idx;
		}
	}
	if (result->type == JoinType::RIGHT_SEMI || result->type == JoinType::RIGHT_ANTI) {
		bind_context.RemoveContext(left_bindings);
	}

	BoundStatement result_stmt;
	result_stmt.types.insert(result_stmt.types.end(), result->left.types.begin(), result->left.types.end());
	result_stmt.types.insert(result_stmt.types.end(), result->right.types.begin(), result->right.types.end());
	result_stmt.names.insert(result_stmt.names.end(), result->left.names.begin(), result->left.names.end());
	result_stmt.names.insert(result_stmt.names.end(), result->right.names.begin(), result->right.names.end());
	result_stmt.plan = CreatePlan(*result);
	return result_stmt;
}

} // namespace duckdb
