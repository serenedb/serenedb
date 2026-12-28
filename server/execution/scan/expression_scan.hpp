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

//! The PhysicalExpressionScan scans a set of expressions
class PhysicalExpressionScan : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::EXPRESSION_SCAN;

 public:
  PhysicalExpressionScan(
    PhysicalPlan& physical_plan, std::vector<LogicalType> types,
    std::vector<std::vector<std::unique_ptr<Expression>>> expressions,
    idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXPRESSION_SCAN,
                       std::move(types), estimated_cardinality),
      expressions(std::move(expressions)) {}

  //! The set of expressions to scan
  std::vector<std::vector<std::unique_ptr<Expression>>> expressions;

 public:
  std::unique_ptr<OperatorState> GetOperatorState(
    ExecutionContext& context) const override;
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  bool ParallelOperator() const override { return true; }

 public:
  bool IsFoldable() const;
  void EvaluateExpression(
    ClientContext& context, idx_t expression_idx,
    optional_ptr<DataChunk> child_chunk, DataChunk& result,
    optional_ptr<DataChunk> temp_chunk_ptr = nullptr) const;

 private:
  void EvaluateExpressionInternal(ClientContext& context, idx_t expression_idx,
                                  optional_ptr<DataChunk> child_chunk,
                                  DataChunk& result,
                                  DataChunk& temp_chunk) const;
};

}  // namespace duckdb
