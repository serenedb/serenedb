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
#include "server/planner/bound_query_node.hpp"

namespace duckdb {

struct DynamicFilterData;

//! Represents a physical ordering of the data. Note that this will not change
//! the data but only add a selection vector.
class PhysicalTopN : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::TOP_N;

 public:
  PhysicalTopN(PhysicalPlan& physical_plan, std::vector<LogicalType> types,
               std::vector<BoundOrderByNode> orders, idx_t limit, idx_t offset,
               std::shared_ptr<DynamicFilterData> dynamic_filter_p,
               idx_t estimated_cardinality, std::vector<idx_t> projections_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::TOP_N,
                       std::move(types), estimated_cardinality),
      orders(std::move(orders)),
      limit(limit),
      offset(offset),
      dynamic_filter(std::move(dynamic_filter_p)),
      projections(std::move(projections_p)) {}

  std::vector<BoundOrderByNode> orders;
  idx_t limit;
  idx_t offset;
  //! Dynamic table filter (if any)
  std::shared_ptr<DynamicFilterData> dynamic_filter;
  std::vector<idx_t> projections;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  ProgressData GetProgress(ClientContext&, GlobalSourceState&) const override {
    return ProgressData::Of(1, 1);
  }
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  OperatorPartitionData GetPartitionData(
    ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
    LocalSourceState& lstate,
    const OperatorPartitionInfo& partition_info) const override;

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
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;
  SinkFinalizeType Finalize(Pipeline& pipeline, Event& event,
                            ClientContext& context,
                            OperatorSinkFinalizeInput& input) const override;
  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  bool IsSink() const override { return true; }
  bool ParallelSink() const override { return true; }

  struct OrderParam {
    std::string expression;
    OrderType type;
  };

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;
  static void TopNParamsToString(
    InsertionOrderPreservingMap<std::string>& result, idx_t limit, idx_t offset,
    std::span<const OrderParam> order_params);
  static void TopNParamsToString(
    InsertionOrderPreservingMap<std::string>& result, idx_t limit, idx_t offset,
    std::span<const BoundOrderByNode> orders);
};

}  // namespace duckdb
