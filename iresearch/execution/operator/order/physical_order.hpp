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

#include <span>

#include "iresearch/common/sorting/sort.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/planner/bound_query_node.hpp"

namespace duckdb {

//! PhysicalOrder sorts the input data
class PhysicalOrder : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::ORDER_BY;

 public:
  PhysicalOrder(PhysicalPlan& physical_plan, ClientContext& context,
                std::span<const LogicalType> input_types,
                std::vector<LogicalType> types,
                std::vector<BoundOrderByNode> orders,
                std::vector<idx_t> projections, std::optional<SortTop> top,
                idx_t estimated_cardinality);

  std::vector<BoundOrderByNode> orders;
  std::vector<idx_t> projections;
  Sort sort;

 public:
  //===--------------------------------------------------------------------===//
  // Source Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  ProgressData GetSinkProgress(ClientContext& context, GlobalSinkState& gstate,
                               ProgressData source_progress) const override;

  bool IsSource() const override { return true; }

  bool ParallelSource() const override { return true; }

  bool SupportsPartitioning(
    const OperatorPartitionInfo& partition_info) const override {
    if (partition_info.RequiresPartitionColumns()) {
      return false;
    }
    return true;
  }

  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::FIXED_ORDER;
  }

 public:
  //===--------------------------------------------------------------------===//
  // Sink Interface
  //===--------------------------------------------------------------------===//
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }
  bool SinkOrderDependent() const override { return false; }

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
