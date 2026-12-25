#include "iresearch/execution/operator/aggregate/grouped_aggregate_data.hpp"

#include "iresearch/common/sorting/ordered_words.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/buffer_manager.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>

namespace duckdb {

idx_t GroupedAggregateData::GroupCount() const {
	return groups.size();
}

const std::vector<std::vector<ProjectionIndex>> &GroupedAggregateData::GetGroupingFunctions() const {
	return grouping_functions;
}

bool GroupedAggregateData::KeepsValues() const {
	return absl::c_any_of(bindings, [](const BoundAggregateExpression *aggregate) {
		const auto &function = aggregate->Function();
		return function.HasStateDestructorCallback() || function.GetConcatenation() != AggregateConcatenation::NONE;
	});
}

bool GroupedAggregateData::CanLimitGroups(const std::vector<std::unique_ptr<Expression>> &groups,
                                          const std::vector<std::unique_ptr<Expression>> &aggregates,
                                          const std::vector<GroupingSet> &grouping_sets, bool has_grouping_functions) {
	if (groups.empty() || grouping_sets.size() > 1 || has_grouping_functions ||
	    (!grouping_sets.empty() && grouping_sets[0].size() != groups.size())) {
		return false;
	}
	for (auto &aggregate : aggregates) {
		auto &bound = aggregate->Cast<BoundAggregateExpression>();
		if (bound.IsDistinct() || bound.GetOrderBys()) {
			return false;
		}
	}
	return true;
}

static constexpr idx_t MAXIMUM_THREADS_WITH_LOOKUPS = 2;

bool GroupedAggregateData::LimitFitsInMemory(ClientContext &context, const idx_t limit) {
	static constexpr idx_t MEMORY_PER_GROUP = 512;
	return limit <= BufferManager::GetBufferManager(context).GetOperatorMemoryLimit() / MEMORY_PER_GROUP;
}

static bool BoundSavesRows(ClientContext &context, const idx_t limit, const idx_t groups, const idx_t rows,
                           const double rows_per_kept_group) {
	if (limit > groups / 2) {
		return false;
	}
	const auto threads = TaskScheduler::QueryThreads(context);
	if (threads <= MAXIMUM_THREADS_WITH_LOOKUPS) {
		return true;
	}
	const auto count = static_cast<double>(groups);
	const auto part = static_cast<double>(limit) / count;
	const auto rows_per_group = static_cast<double>(rows) / count;
	const auto times_kept = std::min(static_cast<double>(threads), rows_per_group) - std::log(part);
	return rows_per_kept_group * part * times_kept <= rows_per_group * (1 - part);
}

bool GroupedAggregateData::LimitCutsGroups(ClientContext &context, const idx_t limit, const idx_t groups,
                                           const idx_t rows, const bool has_aggregates) {
	static constexpr double ROWS_PER_KEPT_GROUP = 5;
	if (limit <= MAXIMUM_UNPARTITIONED_GROUPS) {
		return true;
	}
	return LimitFitsInMemory(context, limit) &&
	       (has_aggregates ? BoundSavesRows(context, limit, groups, rows, ROWS_PER_KEPT_GROUP) : limit <= groups / 2);
}

bool GroupedAggregateData::TopCutsGroups(ClientContext &context, const idx_t limit, const idx_t groups,
                                         const idx_t rows) {
	static constexpr double ROWS_PER_KEPT_GROUP = 3;
	if (limit <= MAXIMUM_UNPARTITIONED_GROUPS) {
		return true;
	}
	return LimitFitsInMemory(context, limit) && BoundSavesRows(context, limit, groups, rows, ROWS_PER_KEPT_GROUP);
}

bool GroupedAggregateData::LimitSavesRows(ClientContext &context, const idx_t limit, const double part_read,
                                          const idx_t rows) {
	static constexpr double ROWS_PER_KEPT_GROUP = 7;
	const auto looks_up = TaskScheduler::QueryThreads(context) <= MAXIMUM_THREADS_WITH_LOOKUPS;
	const auto all_rows = static_cast<double>(rows);
	return looks_up || part_read * all_rows + ROWS_PER_KEPT_GROUP * static_cast<double>(limit) < all_rows;
}

bool GroupedAggregateData::HasNestedKeys(const std::vector<std::unique_ptr<Expression>> &groups) {
	return absl::c_any_of(groups, [](const auto &group) { return irs::IsEncodedKey(group->GetReturnType()); });
}

void GroupedAggregateData::InitializeGroupby(std::vector<std::unique_ptr<Expression>> groups,
                                             std::vector<std::unique_ptr<Expression>> expressions,
                                             std::vector<std::vector<ProjectionIndex>> grouping_functions) {
	InitializeGroupbyGroups(std::move(groups));
	std::vector<LogicalType> payload_types_filters;

	SetGroupingFunctions(grouping_functions);

	filter_count = 0;
	for (auto &expr : expressions) {
		D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
		D_ASSERT(expr->IsAggregate());
		auto &aggr = expr->Cast<BoundAggregateExpression>();
		bindings.push_back(&aggr);

		aggregate_return_types.push_back(aggr.GetReturnType());
		for (auto &child : aggr.GetChildren()) {
			payload_types.push_back(child->GetReturnType());
		}
		if (aggr.GetFilter()) {
			filter_count++;
			payload_types_filters.push_back(aggr.GetFilter()->GetReturnType());
		}
		if (!aggr.Function().HasStateCombineCallback()) {
			throw InternalException("Aggregate function %s is missing a combine method", aggr.Function().GetName());
		}
		aggregates.push_back(std::move(expr));
	}
	for (const auto &pay_filters : payload_types_filters) {
		payload_types.push_back(pay_filters);
	}
}

void GroupedAggregateData::InitializeDistinct(const std::unique_ptr<Expression> &aggregate,
                                              const std::vector<std::unique_ptr<Expression>> *groups_p) {
	auto &aggr = aggregate->Cast<BoundAggregateExpression>();
	D_ASSERT(aggr.IsDistinct());

	// Add the (empty in ungrouped case) groups of the aggregates
	InitializeDistinctGroups(groups_p);

	// bindings.push_back(&aggr);
	filter_count = 0;
	aggregate_return_types.push_back(aggr.GetReturnType());
	for (idx_t i = 0; i < aggr.GetChildren().size(); i++) {
		auto &child = aggr.GetChildren()[i];
		group_types.push_back(child->GetReturnType());
		groups.push_back(child->Copy());
		payload_types.push_back(child->GetReturnType());
		if (aggr.GetFilter()) {
			filter_count++;
		}
	}
	if (!aggr.Function().HasStateCombineCallback()) {
		throw InternalException("Aggregate function %s is missing a combine method", aggr.Function().GetName());
	}
}

void GroupedAggregateData::InitializeDistinctGroups(const std::vector<std::unique_ptr<Expression>> *groups_p) {
	if (!groups_p) {
		return;
	}
	for (auto &expr : *groups_p) {
		group_types.push_back(expr->GetReturnType());
		groups.push_back(expr->Copy());
	}
}

void GroupedAggregateData::InitializeGroupbyGroups(std::vector<std::unique_ptr<Expression>> groups) {
	// Add all the expressions of the group by clause
	for (auto &expr : groups) {
		group_types.push_back(expr->GetReturnType());
	}
	this->groups = std::move(groups);
}

void GroupedAggregateData::SetGroupingFunctions(std::vector<std::vector<ProjectionIndex>> &functions) {
	grouping_functions.reserve(functions.size());
	for (idx_t i = 0; i < functions.size(); i++) {
		grouping_functions.push_back(std::move(functions[i]));
	}
}

} // namespace duckdb
