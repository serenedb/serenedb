//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/aggregate/grouped_aggregate_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate_function.hpp"
#include "iresearch/parser/group_by_node.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

class GroupedAggregateData {
public:
	// Unpartitioned hash tables become expensive to Combine at large sizes
	static constexpr idx_t MAXIMUM_UNPARTITIONED_GROUPS = 100000;

	GroupedAggregateData() {
	}
	//! The groups
	std::vector<std::unique_ptr<Expression>> groups;
	//! The set of GROUPING functions
	std::vector<std::vector<ProjectionIndex>> grouping_functions;
	//! The group types
	std::vector<LogicalType> group_types;
	std::vector<std::unique_ptr<BaseStatistics>> group_stats;

	//! The aggregates that have to be computed
	std::vector<std::unique_ptr<Expression>> aggregates;
	//! The payload types
	std::vector<LogicalType> payload_types;
	//! The aggregate return types
	std::vector<LogicalType> aggregate_return_types;
	//! Pointers to the aggregates
	std::vector<BoundAggregateExpression *> bindings;
	idx_t filter_count;
	GroupLimit group_limit;
	optional_idx minimum_aggregate;
	int64_t minimum = 0;
	ExpressionType minimum_comparison = ExpressionType::INVALID;
	Value minimum_value;

public:
	idx_t GroupCount() const;
	bool StopsAtLimit() const {
		return aggregates.empty() && group_limit.TakesFirstGroups();
	}
	bool KeepsValues() const;

	const std::vector<std::vector<ProjectionIndex>> &GetGroupingFunctions() const;

	static bool CanLimitGroups(const std::vector<std::unique_ptr<Expression>> &groups,
	                           const std::vector<std::unique_ptr<Expression>> &aggregates,
	                           const std::vector<GroupingSet> &grouping_sets, bool has_grouping_functions);
	static bool LimitFitsInMemory(ClientContext &context, idx_t limit);
	static bool LimitCutsGroups(ClientContext &context, idx_t limit, idx_t groups, idx_t rows, bool has_aggregates);
	static bool LimitSavesRows(ClientContext &context, idx_t limit, double part_read, idx_t rows);
	static bool TopCutsGroups(ClientContext &context, idx_t limit, idx_t groups, idx_t rows);
	static bool HasNestedKeys(const std::vector<std::unique_ptr<Expression>> &groups);

	void InitializeGroupby(std::vector<std::unique_ptr<Expression>> groups, std::vector<std::unique_ptr<Expression>> expressions,
	                       std::vector<std::vector<ProjectionIndex>> grouping_functions);

	//! Initialize a GroupedAggregateData object for use with distinct aggregates
	void InitializeDistinct(const std::unique_ptr<Expression> &aggregate, const std::vector<std::unique_ptr<Expression>> *groups_p);

private:
	void InitializeDistinctGroups(const std::vector<std::unique_ptr<Expression>> *groups);
	void InitializeGroupbyGroups(std::vector<std::unique_ptr<Expression>> groups);
	void SetGroupingFunctions(std::vector<std::vector<ProjectionIndex>> &functions);
};

} // namespace duckdb
