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
#include "server/planner/expression/window.hpp"

namespace duckdb {

//! PhysicalStreamingWindow implements streaming window functions (i.e. with an
//! empty OVER clause)
class PhysicalStreamingWindow : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::STREAMING_WINDOW;

  static bool IsStreamingFunction(ClientContext& context,
                                  BoundWindowExpression& wexpr);

 public:
  PhysicalStreamingWindow(
    PhysicalPlan& physical_plan, std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> select_list,
    idx_t estimated_cardinality,
    PhysicalOperatorType type = PhysicalOperatorType::STREAMING_WINDOW)
    : PhysicalOperator(physical_plan, type, std::move(types),
                       estimated_cardinality),
      select_list(std::move(select_list)) {}

  //! The projection list of the WINDOW statement
  std::vector<std::unique_ptr<Expression>> select_list;

 public:
  std::unique_ptr<GlobalOperatorState> GetGlobalOperatorState(
    ClientContext& context) const override;

  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;

  OperatorFinalizeResultType FinalExecute(ExecutionContext& context,
                                          DataChunk& chunk,
                                          GlobalOperatorState& gstate,
                                          OperatorState& state) const final;

  bool RequiresFinalExecute() const final { return true; }

  OrderPreservationType OperatorOrder() const override {
    return OrderPreservationType::FIXED_ORDER;
  }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

 private:
  void ExecuteFunctions(ExecutionContext& context, DataChunk& chunk,
                        DataChunk& delayed,
                        GlobalOperatorState& gstate_p) const;
  void ExecuteInput(ExecutionContext& context, DataChunk& delayed,
                    DataChunk& input, DataChunk& chunk,
                    GlobalOperatorState& gstate) const;
  void ExecuteDelayed(ExecutionContext& context, DataChunk& delayed,
                      DataChunk& input, DataChunk& chunk,
                      GlobalOperatorState& gstate) const;
  void ExecuteShifted(ExecutionContext& context, DataChunk& delayed,
                      DataChunk& input, DataChunk& chunk,
                      GlobalOperatorState& gstate) const;
};

}  // namespace duckdb
