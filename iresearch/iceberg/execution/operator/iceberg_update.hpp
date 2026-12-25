//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution/operator/iceberg_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/operator/logical_delete.hpp"
#include "iresearch/common/multi_file/multi_file_reader.hpp"

#include "iresearch/iceberg/execution/operator/iceberg_insert.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/table/iceberg_table_schema_version.hpp"
#include "iresearch/iceberg/catalog/rest/catalog_entry/schema/iceberg_schema_entry.hpp"

namespace duckdb {

class IcebergUpdate : public PhysicalOperator {
public:
	IcebergUpdate(PhysicalPlan &physical_plan, IcebergTableSchemaVersion &table, std::vector<PhysicalIndex> columns,
	              PhysicalOperator &child, PhysicalOperator &delete_op, std::vector<std::unique_ptr<Expression>> expressions,
	              std::vector<std::unique_ptr<Expression>> bound_defaults);

	//! The table to update
	IcebergTableSchemaVersion &table;
	//! The order of to-be-inserted columns
	std::vector<PhysicalIndex> columns;
	//! The delete operator for deleting the old data
	PhysicalOperator &delete_op;
	//! Index of the _row_id column in the input scan chunk (v3 only)
	optional_idx row_id_index;
	std::vector<std::unique_ptr<Expression>> expressions;

public:
	static IcebergUpdate &PlanUpdateOperator(ClientContext &context, PhysicalPlanGenerator &planner,
	                                         IcebergTableSchemaVersion &table, LogicalUpdate &op,
	                                         PhysicalOperator &child_plan, IcebergCopyInput &copy_input);

public:
	// Operator interface
	std::unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	std::unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const override;
	OperatorFinalResultType OperatorFinalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                                         OperatorFinalizeInput &input) const override;

	bool ParallelOperator() const override {
		return true;
	}

	bool RequiresFinalExecute() const override {
		return true;
	}

	bool RequiresOperatorFinalize() const override {
		return true;
	}

	std::string GetName() const override;
	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

} // namespace duckdb
