//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/operator/logical_recursive_cte.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/planner/operator/logical_cte.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/planner/binder.hpp"

namespace duckdb {

class LogicalRecursiveCTE : public LogicalCTE {
	LogicalRecursiveCTE();

public:
	LogicalPlanSQLExportResult ToSQL(LogicalPlanSQLExportContext &context,
	                                 const LogicalPlanVerificationPath &path) override;

	static constexpr const LogicalOperatorType TYPE = LogicalOperatorType::LOGICAL_RECURSIVE_CTE;

public:
	LogicalRecursiveCTE(Identifier ctename_p, TableIndex table_index, idx_t column_count, bool union_all,
	                    std::vector<std::unique_ptr<Expression>> key_targets, std::unique_ptr<LogicalOperator> top,
	                    std::unique_ptr<LogicalOperator> bottom);

	bool union_all;
	// Flag if recurring table is referenced, if not we do not copy ht into ColumnDataCollection
	bool ref_recurring;
	std::vector<std::unique_ptr<Expression>> key_targets;
	std::vector<std::unique_ptr<Expression>> payload_aggregates;
	std::vector<LogicalType> internal_types;

public:
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;

	std::vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, column_count);
	}

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<LogicalOperator> Deserialize(Deserializer &deserializer);

	std::vector<TableIndex> GetTableIndex() const override;
	std::string GetName() const override;

private:
	friend class LogicalPlanSQLExportContext;
	LogicalPlanVerificationResult<LogicalPlanSQLExportRelation>
	ExportSQLDefinition(LogicalPlanSQLExportContext &context, const LogicalPlanVerificationPath &path,
	                    const Identifier &name);

protected:
	void ResolveTypes() override;
};
} // namespace duckdb
