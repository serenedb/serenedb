//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/operator/projection/physical_tableinout_function.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/table_function.hpp"
#include "iresearch/planner/table_filter_set.hpp"

namespace duckdb {

class PhysicalTableInOutFunction : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::INOUT_FUNCTION;

public:
	PhysicalTableInOutFunction(PhysicalPlan &physical_plan, std::vector<LogicalType> types, BoundTableFunction function_p,
	                           std::unique_ptr<FunctionData> bind_data_p, std::vector<ColumnIndex> column_ids_p,
	                           std::vector<idx_t> projection_ids_p, std::unique_ptr<TableFilterSet> table_filters_p,
	                           idx_t estimated_cardinality, std::vector<column_t> projected_input);

public:
	std::unique_ptr<OperatorState> GetOperatorState(ExecutionContext &context) const override;
	std::unique_ptr<GlobalOperatorState> GetGlobalOperatorState(ClientContext &context) const override;
	static void SetOrdinality(DataChunk &chunk, const optional_idx &ordinality_column_idx, const idx_t &ordinality_idx,
	                          const idx_t &ordinality);
	OperatorResultType ExecuteBatched(ExecutionContext &context, TableFunctionInput &data, DataChunk &input,
	                                  DataChunk &chunk, OperatorState &state) const;
	OperatorResultType Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
	                           GlobalOperatorState &gstate, OperatorState &state) const override;
	OperatorFinalizeResultType FinalExecute(ExecutionContext &context, DataChunk &chunk, GlobalOperatorState &gstate,
	                                        OperatorState &state) const override;

	bool ParallelOperator() const override {
		return true;
	}

	bool RequiresFinalExecute() const override {
		return function.in_out_function_final;
	}

	InsertionOrderPreservingMap<std::string> ParamsToString() const override;
	InsertionOrderPreservingMap<ExplainValue> ParamsToValue() const override;

	//! Information for WITH ORDINALITY
	optional_idx ordinality_idx;
	optional_idx bound_role;
	//! The arguments of a function with batch_projected_input, evaluated over each input chunk
	std::vector<std::unique_ptr<Expression>> arguments;

	OrderPreservationType OperatorOrder() const override {
		return function.order_preservation_type;
	}

private:
	//! The table function
	BoundTableFunction function;
	//! Bind data of the function
	std::unique_ptr<FunctionData> bind_data;
	//! The set of column ids to fetch
	std::vector<ColumnIndex> column_ids;
	//! The projected-out column ids
	std::vector<idx_t> projection_ids;
	//! Filters pushed into the table in-out function
	std::unique_ptr<TableFilterSet> table_filters;
	//! The set of input columns to project out
	std::vector<column_t> projected_input;
};

} // namespace duckdb
