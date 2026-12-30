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

#include <span>

#include "server/execution/operator.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! PhysicalUnnest implements the physical UNNEST operation
class PhysicalUnnest : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::UNNEST;

 public:
  PhysicalUnnest(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
                 std::vector<std::unique_ptr<Expression>> select_list,
                 idx_t estimated_cardinality,
                 PhysicalOperatorType type = PhysicalOperatorType::UNNEST);

  //! The projection list of the UNNEST
  //! E.g. SELECT 1, UNNEST([1]), UNNEST([2, 3]); has two UNNESTs in its
  //! select_list
  std::vector<std::unique_ptr<Expression>> select_list;

 public:
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override {
    return PhysicalUnnest::GetState(context, select_list);
  }
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState&,
                             OperatorState& state) const override {
    return ExecuteInternal(context, input, chunk, state, select_list);
  }

  bool ParallelOperator() const override { return true; }

 public:
  static std::unique_ptr<OperatorState> GetState(
    ExecutionContext& context,
    std::span<const std::unique_ptr<Expression>> select_list);
  //! Executes the UNNEST operator internally and emits a chunk of unnested
  //! data. If include_input is set, then the resulting chunk also contains
  //! vectors for all non-UNNEST columns in the projection. If include_input is
  //! not set, then the UNNEST behaves as a table function and only emits the
  //! unnested data.
  static OperatorResultType ExecuteInternal(
    ExecutionContext& context, DataChunk& input, DataChunk& chunk,
    OperatorState& state,
    std::span<const std::unique_ptr<Expression>> select_list,
    bool include_input = true);
};

}  // namespace duckdb
