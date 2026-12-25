//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_order.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/bound_query_node.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/range_split.hpp"
#include "iresearch/storage/statistics/base_statistics.hpp"

namespace duckdb {

//! LogicalOrder represents an ORDER BY clause, sorting the data
class LogicalOrder : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_ORDER_BY;

public:
	explicit LogicalOrder(std::vector<BoundOrderByNode> orders);

	std::vector<BoundOrderByNode> orders;
	std::vector<ProjectionIndex> projection_map;
	std::optional<RangeSplit> split;

public:
	std::vector<ColumnBinding> GetColumnBindings() override;

	bool HasProjectionMap() const override {
		return !projection_map.empty();
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

protected:
	void ResolveTypes() override;
	optional_ptr<LogicalOperator> GetBindingChild() override;
	void DeriveColumnBindings(std::vector<ColumnBinding> &bindings) override;
};
} // namespace duckdb
