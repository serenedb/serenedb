//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_window.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/logical_operator.hpp"

namespace duckdb {

//! LogicalAggregate represents an aggregate operation with (optional) GROUP BY
//! operator.
class LogicalWindow : public LogicalOperator {
public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_WINDOW;

public:
	explicit LogicalWindow(TableIndex window_index)
	    : LogicalOperator(LogicalOperatorType::LOGICAL_WINDOW), window_index(window_index) {
	}

	TableIndex window_index;

public:
	std::vector<ColumnBinding> GetColumnBindings() override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);
	std::vector<TableIndex> GetTableIndex() const override;
	std::string GetName() const override;

protected:
	void ResolveTypes() override;
	optional_ptr<LogicalOperator> GetBindingChild() override;
	void DeriveColumnBindings(std::vector<ColumnBinding> &bindings) override;
};
} // namespace duckdb
