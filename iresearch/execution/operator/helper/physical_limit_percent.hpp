////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/bound_result_modifier.hpp"
#include "iresearch/planner/expression.hpp"

namespace duckdb {

//! PhyisicalLimitPercent represents the LIMIT PERCENT operator
class PhysicalLimitPercent : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::LIMIT_PERCENT;

 public:
  PhysicalLimitPercent(PhysicalPlan& physical_plan,
                       std::vector<LogicalType> types,
                       BoundLimitNode limit_val_p, BoundLimitNode offset_val_p,
                       idx_t estimated_cardinality);

  BoundLimitNode limit_val;
  BoundLimitNode offset_val;

 public:
  bool SinkOrderDependent() const override { return true; }

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  void SourceFinished(ClientContext& context,
                      GlobalSourceState& gstate) const override;

  bool IsSource() const override { return true; }

 public:
  // Sink Interface
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;

  bool IsSink() const override { return true; }

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
