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

#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/execution/physical_operator.hpp"

namespace duckdb {

//! PhysicalPositionalJoin represents a cross product between two tables
class PhysicalPositionalJoin : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::POSITIONAL_JOIN;

 public:
  PhysicalPositionalJoin(PhysicalPlan& physical_plan,
                         std::vector<LogicalType> types, PhysicalOperator& left,
                         PhysicalOperator& right, idx_t estimated_cardinality);

 public:
  // Operator Interface
  OperatorResultType Execute(ExecutionContext& context, DataChunk& input,
                             DataChunk& chunk, GlobalOperatorState& gstate,
                             OperatorState& state) const override;
  OrderPreservationType OperatorOrder() const override {
    return OrderPreservationType::FIXED_ORDER;
  }

 public:
  // Source interface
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
  bool SinkOrderDependent() const override { return true; }

 public:
  void BuildPipelines(Pipeline& current, MetaPipeline& meta_pipeline) override;
  std::vector<std::reference_wrapper<const PhysicalOperator>> GetSources()
    const override;
};

}  // namespace duckdb
