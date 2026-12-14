#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"
#include "iresearch/function/scalar/generic_common.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/function/scalar/system_functions.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/scalar_function_catalog_entry.hpp"

#include <absl/algorithm/container.h>

#include <bit>

namespace duckdb {

unique_ptr<LogicalOperator> Binder::PlanFilter(unique_ptr<Expression> condition, unique_ptr<LogicalOperator> root) {
	PlanSubqueries(condition, root);
	auto filter = make_uniq<LogicalFilter>(std::move(condition));
	filter->AddChild(std::move(root));
	return std::move(filter);
}

bool Binder::DebugAggregateStateExportVerify(BoundSelectNode &statement, unique_ptr<LogicalOperator> &root) {
	if (!Settings::Get<DebugVerifyAggregateStateExportSetting>(context)) {
		return false;
	}
	if (statement.groups.grouping_sets.size() > 1 || !statement.grouping_functions.empty()) {
		// verification is not supported with multiple grouping sets / grouping functions (yet?)
		return false;
	}
	for (auto &aggr : statement.aggregates) {
		if (aggr->GetAlias() == "__collated_group") {
			// collated GROUP BY adds first() aggregates to preserve original values - skip verification since
			// ExtractPivotAggregates relies on the __collated_group alias to filter them out
			return false;
		}
		auto &res_type = aggr->GetReturnType();
		if (res_type.IsAggregateState()) {
			// already an aggregate state export - skip verification
			return false;
		}
	}

	// we transform a query like "SELECT grp, SUM(col) FROM tbl GROUP BY grp" into
	// "SELECT grp, first(finalize(sum_state)) FROM (SELECT grp, SUM(col) export_state FROM tbl GROUP BY grp) GROUP BY
	// grp the second grouping is technically not necessary - we add this just so that subsequent binding remains
	// correct first push an aggregate that actually does the state export
	vector<unique_ptr<Expression>> finalize_expressions;
	vector<unique_ptr<Expression>> final_group_expressions;
	vector<unique_ptr<Expression>> final_aggregates;
	auto intermediate_group_index = GenerateTableIndex();
	auto intermediate_aggregate_index = GenerateTableIndex();
	auto intermediate_proj_index = GenerateTableIndex();
	// push references to any groups first
	for (idx_t grp_idx = 0; grp_idx < statement.groups.group_expressions.size(); grp_idx++) {
		auto &group = statement.groups.group_expressions[grp_idx];
		auto group_ref = make_uniq<BoundColumnRefExpression>(
		    group->GetReturnType(), ColumnBinding(intermediate_group_index, ProjectionIndex(grp_idx)));

		auto final_group_ref = make_uniq<BoundColumnRefExpression>(
		    group->GetReturnType(),
		    ColumnBinding(intermediate_proj_index, ProjectionIndex(finalize_expressions.size())));

		finalize_expressions.push_back(std::move(group_ref));
		final_group_expressions.push_back(std::move(final_group_ref));
	}
	ErrorData error;
	FunctionBinder function_binder(context);
	for (idx_t aggr_idx = 0; aggr_idx < statement.aggregates.size(); aggr_idx++) {
		auto &aggr = statement.aggregates[aggr_idx];
		auto aggr_expr = unique_ptr_cast<Expression, BoundAggregateExpression>(std::move(aggr));
		aggr = ExportAggregateFunction::Bind(std::move(aggr_expr));

		// create a reference to the exported aggregate state
		auto aggr_state_ref = make_uniq<BoundColumnRefExpression>(
		    aggr->GetReturnType(), ColumnBinding(intermediate_aggregate_index, ProjectionIndex(aggr_idx)));

		// create the "finalize" expression
		vector<unique_ptr<Expression>> finalize_children;
		finalize_children.push_back(std::move(aggr_state_ref));
		auto &finalize_function = Catalog::GetBuiltinEntry<ScalarFunctionCatalogEntry>(context, Identifier("finalize"));
		auto result =
		    function_binder.BindScalarFunction(finalize_function, std::move(finalize_children), error, false, *this);
		if (!result) {
			throw InternalException("Failed to bind finalize during debug verification - %s", error.Message());
		}

		// create the "first" expression
		auto &first_function = Catalog::GetBuiltinEntry<AggregateFunctionCatalogEntry>(context, Identifier("first"));
		auto finalize_ref = make_uniq<BoundColumnRefExpression>(
		    result->GetReturnType(),
		    ColumnBinding(intermediate_proj_index, ProjectionIndex(finalize_expressions.size())));

		vector<pair<Identifier, unique_ptr<Expression>>> first_children;
		first_children.emplace_back(Identifier(), std::move(finalize_ref));
		auto first_fun = function_binder.BindAggregateFunction(first_function, std::move(first_children), error);

		finalize_expressions.push_back(std::move(result));
		final_aggregates.push_back(std::move(first_fun));
	}

	// create the initial aggregate that performs the aggregate state export
	auto aggregate = make_uniq<LogicalAggregate>(intermediate_group_index, intermediate_aggregate_index,
	                                             std::move(statement.aggregates));
	aggregate->groups = std::move(statement.groups.group_expressions);
	aggregate->grouping_sets = statement.groups.grouping_sets;
	aggregate->AddChild(std::move(root));

	// now push the projection that finalizes the states
	auto proj = make_uniq<LogicalProjection>(intermediate_proj_index, std::move(finalize_expressions));
	proj->AddChild(std::move(aggregate));

	// in order for bindings after this point to be correct, we need to push another aggregate
	// this just does grp1, grp2, FIRST(finalize_result), etc
	auto final_aggr =
	    make_uniq<LogicalAggregate>(statement.group_index, statement.aggregate_index, std::move(final_aggregates));
	final_aggr->groups = std::move(final_group_expressions);
	final_aggr->grouping_sets = std::move(statement.groups.grouping_sets);
	final_aggr->AddChild(std::move(proj));
	root = std::move(final_aggr);
	return true;
}

namespace {

struct LateralReference {
	ColumnBinding binding;
	LogicalType type;
};

vector<LateralReference> CollectReferences(const Expression &expr) {
	vector<LateralReference> references;
	column_binding_set_t seen;
	ExpressionIterator::VisitExpressionClass(expr, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression &child) {
		auto &column_ref = child.Cast<BoundColumnRefExpression>();
		if (column_ref.Depth() == 0 && seen.insert(column_ref.Binding()).second) {
			references.push_back({column_ref.Binding(), column_ref.GetReturnType()});
		}
	});
	return references;
}

void RebindColumns(unique_ptr<Expression> &expr, const column_binding_map_t<ColumnBinding> &bindings) {
	ExpressionIterator::VisitExpressionClassMutable(expr, ExpressionClass::BOUND_COLUMN_REF,
	                                                [&](unique_ptr<Expression> &child) {
		                                                auto &column_ref = child->Cast<BoundColumnRefExpression>();
		                                                if (column_ref.Depth() != 0) {
			                                                return;
		                                                }
		                                                auto entry = bindings.find(column_ref.Binding());
		                                                if (entry != bindings.end()) {
			                                                column_ref.BindingMutable() = entry->second;
		                                                }
	                                                });
}

template <class F>
void ForEachKey(BoundResultModifier &modifier, F &&visit) {
	switch (modifier.type) {
	case ResultModifierType::ORDER_MODIFIER:
		for (auto &order : modifier.Cast<BoundOrderModifier>().orders) {
			visit(order.expression);
		}
		break;
	case ResultModifierType::DISTINCT_MODIFIER:
		for (auto &target : modifier.Cast<BoundDistinctModifier>().target_distincts) {
			visit(target);
		}
		break;
	case ResultModifierType::LIMIT_MODIFIER: {
		auto &limit = modifier.Cast<BoundLimitModifier>();
		for (auto bound : {&limit.limit_val, &limit.offset_val}) {
			if (bound->GetExpression()) {
				visit(bound->GetExpression());
			}
		}
		break;
	}
	}
}

bool SkipsRows(const BoundResultModifier &modifier) {
	if (modifier.type != ResultModifierType::LIMIT_MODIFIER) {
		return false;
	}
	auto &offset = modifier.Cast<BoundLimitModifier>().offset_val;
	return offset.Type() != LimitNodeType::UNSET &&
	       (offset.Type() != LimitNodeType::CONSTANT_VALUE || offset.GetConstantValue() != 0);
}

unique_ptr<LogicalOperator> SplitOffset(vector<unique_ptr<BoundResultModifier>> &modifiers) {
	auto &limit = modifiers.back()->Cast<BoundLimitModifier>();
	const bool counted = limit.limit_val.Type() == LimitNodeType::CONSTANT_VALUE &&
	                     limit.offset_val.Type() == LimitNodeType::CONSTANT_VALUE;
	const auto rows = counted ? MinValue(limit.limit_val.GetConstantValue() + limit.offset_val.GetConstantValue(),
	                                     NumericCast<idx_t>(NumericLimits<int64_t>::Maximum()))
	                          : 0;
	auto offset = make_uniq<LogicalLimit>(std::move(limit.limit_val), std::move(limit.offset_val));
	if (counted) {
		limit.limit_val = BoundLimitNode::ConstantValue(NumericCast<int64_t>(rows));
		limit.offset_val = BoundLimitNode();
	} else {
		modifiers.pop_back();
	}
	return offset;
}

} // namespace

unique_ptr<LogicalOperator> Binder::PlanLateralAliases(BoundSelectNode &statement, unique_ptr<LogicalOperator> root) {
	auto &select_list = statement.select_list;
	const auto lateral = statement.lateral_index;
	const idx_t count = select_list.size();
	vector<vector<LateralReference>> references(count);
	vector<idx_t> levels(count, 0);
	vector<bool> referenced(count, false);
	idx_t level_count = 0;
	for (idx_t i = 0; i < count; i++) {
		references[i] = CollectReferences(*select_list[i]);
		for (auto &reference : references[i]) {
			if (reference.binding.table_index != lateral) {
				continue;
			}
			const auto source = reference.binding.column_index.GetIndex();
			referenced[source] = true;
			levels[i] = MaxValue(levels[i], levels[source] + 1);
			level_count = MaxValue(level_count, levels[source] + 1);
		}
	}

	column_binding_map_t<ColumnBinding> current;
	for (idx_t level = 0; level < level_count; level++) {
		const auto index = GenerateTableIndex();
		vector<unique_ptr<Expression>> expressions;
		column_binding_map_t<ColumnBinding> next;
		for (idx_t i = 0; i < count; i++) {
			if (!referenced[i] || levels[i] != level) {
				continue;
			}
			RebindColumns(select_list[i], current);
			const ColumnBinding source(lateral, ProjectionIndex(i));
			next[source] = ColumnBinding(index, ProjectionIndex(expressions.size()));
			auto type = select_list[i]->GetReturnType();
			auto alias = select_list[i]->GetAlias();
			expressions.push_back(std::move(select_list[i]));
			select_list[i] = make_uniq<BoundColumnRefExpression>(std::move(alias), type, source);
			references[i] = {LateralReference {source, std::move(type)}};
		}
		for (auto &item_references : references) {
			for (auto &reference : item_references) {
				if (next.find(reference.binding) != next.end()) {
					continue;
				}
				auto input = current.find(reference.binding);
				if (reference.binding.table_index == lateral && input == current.end()) {
					continue;
				}
				next[reference.binding] = ColumnBinding(index, ProjectionIndex(expressions.size()));
				expressions.push_back(make_uniq<BoundColumnRefExpression>(
				    reference.type, input == current.end() ? reference.binding : input->second));
			}
		}
		auto projection = make_uniq<LogicalProjection>(index, std::move(expressions));
		projection->AddChild(std::move(root));
		root = std::move(projection);
		current = std::move(next);
	}
	for (auto &expr : select_list) {
		RebindColumns(expr, current);
	}
	return root;
}

bool Binder::PlanSortInput(BoundSelectNode &statement, LogicalProjection &projection,
                           unique_ptr<LogicalOperator> &root, unique_ptr<LogicalOperator> &offset) {
	static constexpr idx_t WORD_BITS = 64;
	auto &select_list = projection.expressions;
	auto &modifiers = statement.modifiers;
	if (absl::c_all_of(modifiers, [](const unique_ptr<BoundResultModifier> &modifier) {
		    return modifier->type == ResultModifierType::DISTINCT_MODIFIER;
	    })) {
		return false;
	}
	absl::InlinedVector<uint64_t, 4> postpone((select_list.size() + WORD_BITS - 1) / WORD_BITS);
	bool any_volatile = false;
	for (idx_t i = 0; i < select_list.size(); i++) {
		const bool is_volatile = select_list[i]->IsVolatile();
		postpone[i / WORD_BITS] |= uint64_t {is_volatile} << i % WORD_BITS;
		any_volatile |= is_volatile;
	}
	if (!any_volatile) {
		return false;
	}
	const bool skipping = SkipsRows(*modifiers.back());
	const auto for_each_key = [&](auto &&visit) {
		for (idx_t i = 0; i + skipping < modifiers.size(); i++) {
			ForEachKey(*modifiers[i], visit);
		}
	};
	for_each_key([&](const unique_ptr<Expression> &key) {
		ExpressionIterator::VisitExpressionClass(*key, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression &child) {
			auto &column_ref = child.Cast<BoundColumnRefExpression>();
			if (column_ref.Depth() == 0) {
				D_ASSERT(column_ref.Binding().table_index == statement.projection_index);
				const auto column = column_ref.Binding().column_index.GetIndex();
				postpone[column / WORD_BITS] &= ~(uint64_t {1} << column % WORD_BITS);
			}
		});
	});
	idx_t postponed = 0;
	for (const auto word : postpone) {
		postponed += NumericCast<idx_t>(std::popcount(word));
	}
	if (postponed == 0) {
		return false;
	}
	const auto index = GenerateTableIndex();
	vector<unique_ptr<Expression>> expressions;
	expressions.reserve(select_list.size() - postponed);
	column_binding_map_t<ColumnBinding> lowered;
	lowered.reserve(select_list.size() - postponed);
	for (idx_t i = 0; i < select_list.size(); i++) {
		if (postpone[i / WORD_BITS] >> i % WORD_BITS & 1) {
			continue;
		}
		auto &expr = select_list[i];
		const ColumnBinding binding(index, ProjectionIndex(expressions.size()));
		lowered.emplace(ColumnBinding(statement.projection_index, ProjectionIndex(i)), binding);
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		    expr->Cast<BoundColumnRefExpression>().Depth() == 0) {
			lowered.emplace(expr->Cast<BoundColumnRefExpression>().Binding(), binding);
		}
		auto ref = make_uniq<BoundColumnRefExpression>(expr->GetAlias(), expr->GetReturnType(), binding);
		expressions.push_back(std::move(expr));
		expr = std::move(ref);
	}
	for (idx_t word = 0; word < postpone.size(); word++) {
		for (auto bits = postpone[word]; bits != 0; bits &= bits - 1) {
			ExpressionIterator::VisitExpressionClassMutable(
			    select_list[word * WORD_BITS + NumericCast<idx_t>(std::countr_zero(bits))],
			    ExpressionClass::BOUND_COLUMN_REF, [&](unique_ptr<Expression> &child) {
				    auto &column_ref = child->Cast<BoundColumnRefExpression>();
				    if (column_ref.Depth() != 0) {
					    return;
				    }
				    const auto passed =
				        lowered.try_emplace(column_ref.Binding(), index, ProjectionIndex(expressions.size()));
				    if (passed.second) {
					    expressions.push_back(
					        make_uniq<BoundColumnRefExpression>(column_ref.GetReturnType(), column_ref.Binding()));
				    }
				    column_ref.BindingMutable() = passed.first->second;
			    });
		}
	}
	for_each_key([&](unique_ptr<Expression> &key) { RebindColumns(key, lowered); });
	if (skipping) {
		offset = SplitOffset(modifiers);
	}
	if (!expressions.empty()) {
		auto input = make_uniq<LogicalProjection>(index, std::move(expressions));
		input->AddChild(std::move(root));
		root = std::move(input);
	}
	return true;
}

unique_ptr<LogicalOperator> Binder::CreatePlan(BoundSelectNode &statement) {
	D_ASSERT(statement.from_table.plan);
	auto root = std::move(statement.from_table.plan);

	auto plan_unnests = [&](BoundUnnestMap &unnests) {
		for (idx_t i = unnests.size(); i > 0; i--) {
			auto unnest_depth = i - 1;
			auto entry = unnests.find(unnest_depth);
			if (entry == unnests.end()) {
				throw InternalException("unnests specified at level %d but none were found", unnest_depth);
			}
			auto &unnest_node = entry->second;
			auto unnest = make_uniq<LogicalUnnest>(unnest_node.index);
			unnest->expressions = std::move(unnest_node.expressions);
			// visit the unnest expressions
			for (auto &expr : unnest->expressions) {
				PlanSubqueries(expr, root);
			}
			D_ASSERT(!unnest->expressions.empty());
			unnest->AddChild(std::move(root));
			root = std::move(unnest);
		}
	};

	// GROUP BY expressions containing UNNEST must expand rows before aggregation.
	plan_unnests(statement.unnests.GroupBy());

	if (!statement.aggregates.empty() || !statement.groups.group_expressions.empty() || statement.having) {
		if (!statement.groups.group_expressions.empty()) {
			// visit the groups
			for (auto &group : statement.groups.group_expressions) {
				PlanSubqueries(group, root);
			}
		}
		// now visit all aggregate expressions
		for (auto &expr : statement.aggregates) {
			PlanSubqueries(expr, root);
		}

		if (!DebugAggregateStateExportVerify(statement, root)) {
			// finally create the aggregate node with the group_index and aggregate_index as obtained from the binder
			auto aggregate = make_uniq<LogicalAggregate>(statement.group_index, statement.aggregate_index,
			                                             std::move(statement.aggregates));
			aggregate->groups = std::move(statement.groups.group_expressions);
			aggregate->groupings_index = statement.groupings_index;
			aggregate->grouping_sets = std::move(statement.groups.grouping_sets);
			aggregate->grouping_functions = std::move(statement.grouping_functions);
			aggregate->AddChild(std::move(root));
			root = std::move(aggregate);
		}
	} else if (!statement.groups.grouping_sets.empty()) {
		// edge case: we have grouping sets but no groups or aggregates
		// this can only happen if we have e.g. select 1 from tbl group by ();
		// just output a dummy scan
		root = make_uniq_base<LogicalOperator, LogicalDummyScan>(statement.group_index);
	}

	if (statement.having) {
		PlanSubqueries(statement.having, root);
		auto having = make_uniq<LogicalFilter>(std::move(statement.having));

		having->AddChild(std::move(root));
		root = std::move(having);
	}

	if (!statement.windows.empty()) {
		auto win = make_uniq<LogicalWindow>(statement.window_index);
		win->expressions = std::move(statement.windows);
		// visit the window expressions
		for (auto &expr : win->expressions) {
			PlanSubqueries(expr, root);
		}
		D_ASSERT(!win->expressions.empty());
		win->AddChild(std::move(root));
		root = std::move(win);
	}

	if (statement.qualify) {
		PlanSubqueries(statement.qualify, root);
		auto qualify = make_uniq<LogicalFilter>(std::move(statement.qualify));

		qualify->AddChild(std::move(root));
		root = std::move(qualify);
	}

	plan_unnests(statement.unnests.SelectList());

	for (auto &expr : statement.select_list) {
		PlanSubqueries(expr, root);
	}
	if (statement.lateral_index.IsValid()) {
		root = PlanLateralAliases(statement, std::move(root));
	}

	auto proj = make_uniq<LogicalProjection>(statement.projection_index, std::move(statement.select_list));
	auto &projection = *proj;

	// finish the plan by handling the elements of the QueryNode
	unique_ptr<LogicalOperator> offset;
	if (PlanSortInput(statement, projection, root, offset)) {
		proj->AddChild(VisitQueryNode(statement, std::move(root)));
		root = std::move(proj);
		if (offset) {
			offset->AddChild(std::move(root));
			root = std::move(offset);
		}
	} else {
		proj->AddChild(std::move(root));
		root = VisitQueryNode(statement, std::move(proj));
	}

	// add a prune node if necessary
	if (statement.need_prune) {
		D_ASSERT(root);
		vector<unique_ptr<Expression>> prune_expressions;
		for (idx_t i = 0; i < statement.column_count; i++) {
			prune_expressions.push_back(
			    make_uniq<BoundColumnRefExpression>(projection.expressions[i]->GetReturnType(),
			                                        ColumnBinding(statement.projection_index, ProjectionIndex(i))));
		}
		auto prune = make_uniq<LogicalProjection>(statement.prune_index, std::move(prune_expressions));
		prune->AddChild(std::move(root));
		root = std::move(prune);
	}
	return root;
}

} // namespace duckdb
