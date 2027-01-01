////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "server/execution/operator.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! PhysicalFilter represents a filter operator. It removes non-matching tuples
//! from the result. Note that it does not physically change the data, it only
//! adds a selection vector to the chunk.
class PhysicalFilter : public CachingPhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::FILTER;

 public:
  PhysicalFilter(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                 std::vector<std::unique_ptr<Expression>> select_list,
                 idx_t estimated_cardinality);

  //! The filter expression
  std::unique_ptr<Expression> expression;

 public:
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;

  bool ParallelOperator() const override {
    return !expression->RequiresOrderedExecution();
  }
  bool MapsRows() const override { return !expression->IsVolatile(); }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 protected:
  OperatorResultType ExecuteInternal(ExecutionContext& context,
                                     DataChunk& input, DataChunk& chunk,
                                     GlobalOperatorState& gstate,
                                     OperatorState& state) const override;
};

}  // namespace duckdb
