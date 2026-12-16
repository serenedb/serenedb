#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/operator/list.hpp"
#include "iresearch/planner/operator/logical_dummy_scan.hpp"
#include "iresearch/planner/operator/logical_limit.hpp"
#include "iresearch/planner/query_node/bound_select_node.hpp"

namespace duckdb {

std::unique_ptr<LogicalOperator> Binder::PlanFilter(std::unique_ptr<Expression> condition, std::unique_ptr<LogicalOperator> root) {
	PlanSubqueries(condition, root);
	auto filter = std::make_unique<LogicalFilter>(std::move(condition));
	filter->AddChild(std::move(root));
	return std::move(filter);
}

namespace {

struct LateralReference {
	ColumnBinding binding;
	LogicalType type;
};

std::vector<LateralReference> CollectReferences(const Expression &expr) {
	std::vector<LateralReference> references;
	column_binding_set_t seen;
	ExpressionIterator::VisitExpressionClass(expr, ExpressionClass::BOUND_COLUMN_REF, [&](const Expression &child) {
		auto &column_ref = child.Cast<BoundColumnRefExpression>();
		if (column_ref.Depth() == 0 && seen.insert(column_ref.Binding()).second) {
			references.push_back({column_ref.Binding(), column_ref.GetReturnType()});
		}
	});
	return references;
}

void RebindColumns(std::unique_ptr<Expression> &expr, const column_binding_map_t<ColumnBinding> &bindings) {
	ExpressionIterator::VisitExpressionClassMutable(expr, ExpressionClass::BOUND_COLUMN_REF,
	                                                [&](std::unique_ptr<Expression> &child) {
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

} // namespace

std::unique_ptr<LogicalOperator> Binder::PlanLateralAliases(BoundSelectNode &statement, std::unique_ptr<LogicalOperator> root) {
	auto &select_list = statement.select_list;
	const auto lateral = statement.lateral_index;
	const idx_t count = select_list.size();
	std::vector<std::vector<LateralReference>> references(count);
	std::vector<idx_t> levels(count, 0);
	std::vector<bool> referenced(count, false);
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
		std::vector<std::unique_ptr<Expression>> expressions;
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
			select_list[i] = std::make_unique<BoundColumnRefExpression>(std::move(alias), type, source);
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
				expressions.push_back(std::make_unique<BoundColumnRefExpression>(
				    reference.type, input == current.end() ? reference.binding : input->second));
			}
		}
		auto projection = std::make_unique<LogicalProjection>(index, std::move(expressions));
		projection->AddChild(std::move(root));
		root = std::move(projection);
		current = std::move(next);
	}
	for (auto &expr : select_list) {
		RebindColumns(expr, current);
	}
	return root;
}

std::unique_ptr<LogicalOperator> Binder::CreatePlan(BoundSelectNode &statement) {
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
			auto unnest = std::make_unique<LogicalUnnest>(unnest_node.index);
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

		// finally create the aggregate node with the group_index and aggregate_index as obtained from the binder
		auto aggregate = std::make_unique<LogicalAggregate>(statement.group_index, statement.aggregate_index,
		                                             std::move(statement.aggregates));
		aggregate->groups = std::move(statement.groups.group_expressions);
		aggregate->groupings_index = statement.groupings_index;
		aggregate->grouping_sets = std::move(statement.groups.grouping_sets);
		aggregate->grouping_functions = std::move(statement.grouping_functions);
		aggregate->AddChild(std::move(root));
		root = std::move(aggregate);
	} else if (!statement.groups.grouping_sets.empty()) {
		// edge case: we have grouping sets but no groups or aggregates
		// this can only happen if we have e.g. select 1 from tbl group by ();
		// just output a dummy scan
		root = std::make_unique<LogicalDummyScan>(statement.group_index);
	}

	if (statement.having) {
		PlanSubqueries(statement.having, root);
		auto having = std::make_unique<LogicalFilter>(std::move(statement.having));

		having->AddChild(std::move(root));
		root = std::move(having);
	}

	if (!statement.windows.empty()) {
		auto win = std::make_unique<LogicalWindow>(statement.window_index);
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
		auto qualify = std::make_unique<LogicalFilter>(std::move(statement.qualify));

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

	auto proj = std::make_unique<LogicalProjection>(statement.projection_index, std::move(statement.select_list));
	auto &projection = *proj;
	proj->AddChild(std::move(root));
	root = std::move(proj);

	// finish the plan by handling the elements of the QueryNode
	root = VisitQueryNode(statement, std::move(root));

	// add a prune node if necessary
	if (statement.need_prune) {
		D_ASSERT(root);
		std::vector<std::unique_ptr<Expression>> prune_expressions;
		for (idx_t i = 0; i < statement.column_count; i++) {
			prune_expressions.push_back(
			    std::make_unique<BoundColumnRefExpression>(projection.expressions[i]->GetReturnType(),
			                                        ColumnBinding(statement.projection_index, ProjectionIndex(i))));
		}
		auto prune = std::make_unique<LogicalProjection>(statement.prune_index, std::move(prune_expressions));
		prune->AddChild(std::move(root));
		root = std::move(prune);
	}
	return root;
}

} // namespace duckdb
