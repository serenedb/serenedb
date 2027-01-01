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
#include "server/planner/tableref/pivot.hpp"

namespace duckdb {

//! PhysicalPivot implements the physical PIVOT operation
class PhysicalPivot : public PhysicalOperator {
 public:
  PhysicalPivot(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                PhysicalOperator& child, BoundPivotInfo bound_pivot);

  BoundPivotInfo bound_pivot;
  //! The empty aggregate values
  std::vector<Value> empty_aggregates;

 public:
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  bool ParallelOperator() const override { return true; }
};

}  // namespace duckdb
