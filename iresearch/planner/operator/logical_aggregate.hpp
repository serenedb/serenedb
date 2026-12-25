//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_aggregate.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/enums/tuple_data_layout_enums.hpp"
#include "iresearch/planner/group_limit.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/column_binding.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"
#include "iresearch/parser/group_by_node.hpp"

namespace duckdb {

//! LogicalAggregate represents an aggregate operation with (optional) GROUP BY
//! operator.
class LogicalAggregate : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY;

public:
	LogicalAggregate(TableIndex group_index, TableIndex aggregate_index, std::vector<std::unique_ptr<Expression>> select_list);

	//! The table index for the groups of the LogicalAggregate
	TableIndex group_index;
	//! The table index for the aggregates of the LogicalAggregate
	TableIndex aggregate_index;
	//! The table index for the GROUPING function calls of the LogicalAggregate
	TableIndex groupings_index;
	//! The set of groups (optional).
	std::vector<std::unique_ptr<Expression>> groups;
	//! The set of grouping sets (optional).
	std::vector<GroupingSet> grouping_sets;
	//! The list of grouping function calls (optional)
	std::vector<std::vector<ProjectionIndex>> grouping_functions;
	//! Group statistics (optional)
	std::vector<std::unique_ptr<BaseStatistics>> group_stats;
	//! Whether the inputs to all expression are non-NULL
	TupleDataValidityType distinct_validity;
	GroupLimit group_limit;

public:
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

	std::vector<ColumnBinding> GetColumnBindings() override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	idx_t EstimateCardinality(ClientContext &context) override;
	std::vector<TableIndex> GetTableIndex() const override;
	std::string GetName() const override;

	const Expression &GetExpression(ColumnBinding binding) const;
	const Expression &GetGroupExpression(ProjectionIndex group_index) const;

	bool ReturnsOneRow() const {
		return groups.empty() && grouping_sets.size() <= 1;
	}

protected:
	void ResolveTypes() override;
};
} // namespace duckdb
