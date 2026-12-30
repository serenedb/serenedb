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
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/sort/sort.hpp"
#include "server/planner/bound_query_node.hpp"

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
                idx_t estimated_cardinality)
    : PhysicalOperator(
        physical_plan,
        top ? PhysicalOperatorType::TOP_N : PhysicalOperatorType::ORDER_BY,
        std::move(types), estimated_cardinality),
      orders(std::move(orders)),
      projections(std::move(projections)),
      sort(context, this->orders, input_types, this->projections,
           std::move(top)) {}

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
    ClientContext& context) const override {
    return sort.GetGlobalSourceState(context, *sink_state);
  }
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context,
    const OperatorPartitionInfo& partition_info) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override {
    return sort.GetData(context, chunk, input);
  }
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override {
    return sort.GetProgress(context, gstate);
  }
  ProgressData GetSinkProgress(
    ClientContext&, GlobalSinkState& gstate,
    const ProgressData source_progress) const override {
    return sort.GetSinkProgress(gstate, source_progress);
  }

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
    ExecutionContext& context) const override {
    return sort.GetLocalSinkState(context);
  }
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override {
    return sort.GetGlobalSinkState(context, estimated_cardinality);
  }
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override {
    return sort.Sink(context, chunk, input);
  }
  SinkCombineResultType Combine(
    ExecutionContext& context, OperatorSinkCombineInput& input) const override {
    return sort.Combine(context, input);
  }
  SinkFinalizeType Finalize(Pipeline&, Event&, ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override {
    return sort.Finalize(context, input);
  }

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }
  bool SinkOrderDependent() const override { return false; }

 public:
  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
};

}  // namespace duckdb
