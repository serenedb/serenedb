#include "iresearch/optimizer/remove_redundant_order_keys.hpp"

#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/function/window/window_boundaries_state.hpp"
#include "iresearch/parser/constraints/not_null_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/planner/column_binding_map.hpp"
#include "iresearch/planner/expression/bound_columnref_expression.hpp"
#include "iresearch/planner/expression/bound_window_expression.hpp"
#include "iresearch/planner/expression_binder/base_select_binder.hpp"
#include "iresearch/planner/operator/logical_aggregate.hpp"
#include "iresearch/planner/operator/logical_distinct.hpp"
#include "iresearch/planner/operator/logical_get.hpp"
#include "iresearch/planner/operator/logical_order.hpp"
#include "iresearch/planner/operator/logical_projection.hpp"

#include <absl/algorithm/container.h>

namespace duckdb {

namespace {

class ApplyFunctionalDependencies : public LogicalOperatorVisitor {
public:
	ApplyFunctionalDependencies() {
	}

	void VisitOperator(LogicalOperator &op) override;
	void VisitExpression(std::unique_ptr<Expression> *expression) override;

private:
	void VisitLogicalGet(LogicalGet &get);
	void VisitLogicalAggregate(LogicalAggregate &aggr);
	void VisitLogicalDistinct(LogicalDistinct &distinct);
	void VisitLogicalProjection(LogicalProjection &projection);
	void VisitLogicalOrder(LogicalOrder &order);

	void VisitWindowExpression(BoundWindowExpression &wexpr) const;

	void VisitPartitioning(std::vector<std::unique_ptr<Expression>> &partitions) const;
	void VisitOrderBys(std::vector<BoundOrderByNode> &orders) const;

	std::vector<column_binding_set_t> result;
};

void ApplyFunctionalDependencies::VisitLogicalGet(LogicalGet &get) {
	VisitOperatorChildren(get);
	if (!get.children.empty()) {
		result.clear();
		return;
	}

	// the keys of any table its catalog enforces the unique constraints of - its scan produces each row once
	auto table = get.GetTable();
	if (!table || !get.projected_input.empty() || get.GetColumnIds().empty()) {
		return;
	}
	irs::containers::NodeHashMap<idx_t, ColumnBinding> column_bindings;
	for (auto &binding : get.GetColumnBindings()) {
		auto &column_index = get.GetColumnIndex(binding);
		if (!column_index.HasPrimaryIndex() || column_index.HasChildren() || column_index.IsVirtualColumn()) {
			continue;
		}
		column_bindings.emplace(column_index.GetPrimaryIndex(), binding);
	}
	auto &columns = table->GetColumns();
	auto &constraints = table->GetConstraints();
	irs::containers::NodeHashSet<idx_t> not_null_columns;
	for (auto &constraint : constraints) {
		if (constraint->type == ConstraintType::NOT_NULL) {
			not_null_columns.insert(constraint->Cast<NotNullConstraint>().index.index);
		}
	}
	for (auto &constraint : constraints) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		auto &unique = constraint->Cast<UniqueConstraint>();
		if (unique.IsDeferred()) {
			continue;
		}
		auto &names = unique.GetColumnNames();
		if (!unique.HasIndex() &&
		    !absl::c_all_of(names, [&](const Identifier &name) { return columns.ColumnExists(name); })) {
			continue;
		}
		column_binding_set_t key;
		bool usable = true;
		for (auto &column : unique.GetLogicalIndexes(columns)) {
			auto entry = column_bindings.find(column.index);
			if (entry == column_bindings.end() ||
			    (!unique.IsPrimaryKey() && not_null_columns.find(column.index) == not_null_columns.end())) {
				usable = false;
				break;
			}
			key.insert(entry->second);
		}
		if (usable && !key.empty()) {
			result.push_back(std::move(key));
		}
	}
}

void ApplyFunctionalDependencies::VisitLogicalAggregate(LogicalAggregate &aggr) {
	VisitOperatorChildren(aggr);

	//	TODO: use child FDs to simplify groupings.
	result.clear();

	if (aggr.groups.empty() || aggr.grouping_sets.size() > 1 || !aggr.grouping_functions.empty()) {
		return;
	}
	column_binding_set_t key;
	if (aggr.grouping_sets.empty()) {
		for (auto group_idx : ProjectionIndex::GetIndexes(aggr.groups.size())) {
			key.insert(ColumnBinding(aggr.group_index, group_idx));
		}
	} else {
		for (auto group_idx : aggr.grouping_sets[0]) {
			if (group_idx.GetIndex() >= aggr.groups.size()) {
				return;
			}
			key.insert(ColumnBinding(aggr.group_index, group_idx));
		}
	}
	if (!key.empty()) {
		result.push_back(std::move(key));
	}
}

void ApplyFunctionalDependencies::VisitLogicalDistinct(LogicalDistinct &distinct) {
	VisitOperatorChildren(distinct);

	//	TODO: use child FDs to simplify groupings.
	result.clear();

	column_binding_set_t key;
	bool all_columns = true;
	for (auto &target : distinct.distinct_targets) {
		if (target->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			all_columns = false;
			break;
		}
		key.insert(target->Cast<BoundColumnRefExpression>().Binding());
	}
	if (all_columns && !key.empty()) {
		result.push_back(std::move(key));
	}
}

void ApplyFunctionalDependencies::VisitLogicalProjection(LogicalProjection &projection) {
	VisitOperatorChildren(projection);

	std::vector<column_binding_set_t> child_sets;
	child_sets.swap(result);
	if (child_sets.empty()) {
		return;
	}
	column_binding_map_t<ColumnBinding> forwarded;
	for (auto expr_idx : ProjectionIndex::GetIndexes(projection.expressions.size())) {
		auto &expr = *projection.expressions[expr_idx];
		if (expr.GetExpressionType() == ExpressionType::BOUND_COLUMN_REF) {
			forwarded.emplace(expr.Cast<BoundColumnRefExpression>().Binding(),
			                  ColumnBinding(projection.table_index, expr_idx));
		}
	}
	for (auto &child_set : child_sets) {
		column_binding_set_t key;
		bool complete = true;
		for (auto &binding : child_set) {
			auto entry = forwarded.find(binding);
			if (entry == forwarded.end()) {
				complete = false;
				break;
			}
			key.insert(entry->second);
		}
		if (complete) {
			result.push_back(std::move(key));
		}
	}
}

void ApplyFunctionalDependencies::VisitLogicalOrder(LogicalOrder &order) {
	VisitOperatorChildren(order);

	VisitOrderBys(order.orders);
}

void ApplyFunctionalDependencies::VisitOrderBys(std::vector<BoundOrderByNode> &orders) const {
	if (orders.size() < 2) {
		return;
	}

	//	Remove orderings that are FD on the prefix
	FunctionalDependencies prefix_dependencies;
	prefix_dependencies.Add(*orders[0].expression);
	idx_t kept = 1;
	for (idx_t i = 1; i < orders.size(); i++) {
		if (prefix_dependencies.IsDependent(*orders[i].expression)) {
			continue;
		}
		prefix_dependencies.Add(*orders[i].expression);
		if (kept != i) {
			orders[kept] = std::move(orders[i]);
		}
		kept++;
	}
	orders.erase(orders.begin() + NumericCast<int64_t>(kept), orders.end());

	//	Remove trailing orderings that are FD on a primary key
	if (result.empty()) {
		return;
	}

	column_binding_set_t prefix;
	for (idx_t i = 0; i + 1 < orders.size(); i++) {
		auto &expr = *orders[i].expression;
		if (expr.GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		prefix.insert(expr.Cast<BoundColumnRefExpression>().Binding());
		for (auto &unique_set : result) {
			bool covered = true;
			for (auto &binding : unique_set) {
				if (prefix.find(binding) == prefix.end()) {
					covered = false;
					break;
				}
			}
			if (!covered) {
				continue;
			}
			orders.erase(orders.begin() + NumericCast<int64_t>(i + 1), orders.end());
			return;
		}
	}
}

void ApplyFunctionalDependencies::VisitPartitioning(std::vector<std::unique_ptr<Expression>> &partitions) const {
	//	Remove partitioning keys that are FD on the others
	FunctionalDependencies others;
	for (auto &partition : partitions) {
		others.Add(*partition);
	}
	idx_t kept = 0;
	for (idx_t i = 0; i < partitions.size(); i++) {
		others.Remove(*partitions[i]);
		if (others.IsDependent(*partitions[i])) {
			continue;
		}
		others.Add(*partitions[i]);
		if (kept != i) {
			partitions[kept] = std::move(partitions[i]);
		}
		kept++;
	}
	partitions.erase(partitions.begin() + NumericCast<int64_t>(kept), partitions.end());

	//	Extract the partitioning references
	column_binding_set_t partition_bindings;
	for (auto &expr : partitions) {
		if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
			continue;
		}
		partition_bindings.insert(expr->Cast<BoundColumnRefExpression>().Binding());
	}

	//	Find the smallest unique set that is covered by the bindings
	optional_idx smallest;
	for (idx_t i = 0; i < result.size(); ++i) {
		auto &unique_set = result.at(i);
		bool covered = true;
		for (auto &binding : unique_set) {
			if (!partition_bindings.count(binding)) {
				covered = false;
				break;
			}
		}
		if (!covered) {
			continue;
		}
		if (!smallest.IsValid() || unique_set.size() < result.at(smallest.GetIndex()).size()) {
			smallest = i;
		}
	}
	if (smallest.IsValid()) {
		//	Replace the partitioning with the unique bindings
		auto &unique_set = result.at(smallest.GetIndex());
		std::vector<std::unique_ptr<Expression>> reduced;
		for (auto &expr : partitions) {
			if (expr->GetExpressionType() != ExpressionType::BOUND_COLUMN_REF) {
				continue;
			}
			const auto &ref = expr->Cast<BoundColumnRefExpression>();
			if (!unique_set.count(ref.Binding())) {
				continue;
			}
			reduced.emplace_back(ref.Copy());
		}
		std::swap(partitions, reduced);
	}
}

void ApplyFunctionalDependencies::VisitWindowExpression(BoundWindowExpression &wexpr) const {
	//	Equivalence 1: Reduce partitioning to minimal functional dependency
	VisitPartitioning(wexpr.PartitionsMutable());

	//	Equivalence 2: Truncate ordering at minimal functional dependency
	VisitOrderBys(wexpr.OrderByMutable());

	//	Equivalence 3: Remove a single ORDER BY if it is FD on the partitioning
	//	Note that this implies that the ordering expression is constant on the partition,
	//	so there is only one peer group, which is the same as having no ORDER BY clause.
	//	A RANGE offset needs the ordering expression: it is an offset from its value.
	auto &partition_bys = wexpr.Partitions();
	auto &order_bys = wexpr.OrderByMutable();
	const bool range_offset =
	    WindowBoundariesState::HasPrecedingRange(wexpr) || WindowBoundariesState::HasFollowingRange(wexpr);
	if (!partition_bys.empty() && order_bys.size() == 1 && !range_offset) {
		std::vector<std::reference_wrapper<Expression>> refs;
		for (auto &arg : partition_bys) {
			refs.emplace_back(*arg);
		}
		if (BaseSelectBinder::IsFunctionallyDependent(order_bys[0].expression, refs)) {
			order_bys.clear();
		}
	}
}

void ApplyFunctionalDependencies::VisitExpression(std::unique_ptr<Expression> *expression) {
	switch ((*expression)->GetExpressionClass()) {
	case ExpressionClass::BOUND_WINDOW:
		VisitWindowExpression((*expression)->Cast<BoundWindowExpression>());
		break;
	default:
		break;
	}
}

void ApplyFunctionalDependencies::VisitOperator(LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_ORDER_BY:
		VisitLogicalOrder(op.Cast<LogicalOrder>());
		break;
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_LIMIT:
		VisitOperatorChildren(op);
		break;
	case LogicalOperatorType::LOGICAL_WINDOW:
		VisitOperatorChildren(op);
		VisitOperatorExpressions(op);
		//	Windowing only adds bindings
		break;
	case LogicalOperatorType::LOGICAL_PROJECTION:
		VisitLogicalProjection(op.Cast<LogicalProjection>());
		break;
	case LogicalOperatorType::LOGICAL_GET:
		VisitLogicalGet(op.Cast<LogicalGet>());
		break;
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
		VisitLogicalAggregate(op.Cast<LogicalAggregate>());
		break;
	case LogicalOperatorType::LOGICAL_DISTINCT:
		VisitLogicalDistinct(op.Cast<LogicalDistinct>());
		break;
	default:
		VisitOperatorChildren(op);
		//	Clear the keys because we don't know if the operator preserves them.
		result.clear();
		break;
	}
}

} // namespace

void RemoveRedundantOrderKeys::Optimize(LogicalOperator &op) {
	ApplyFunctionalDependencies visitor;
	visitor.VisitOperator(op);
}

} // namespace duckdb
