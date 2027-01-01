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

#include "iresearch/utils/containers/reference_map.hpp"
#include "server/execution/aggregate/base_hashtable.hpp"
#include "server/execution/operator.hpp"
#include "server/planner/operator/group_limit.hpp"

namespace duckdb {

class ClientContext;
class PerfectAggregateHashTable;

//! PhysicalPerfectHashAggregate performs a group-by and aggregation using a
//! perfect hash table
class PhysicalPerfectHashAggregate : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::PERFECT_HASH_GROUP_BY;

 public:
  PhysicalPerfectHashAggregate(
    PhysicalPlan& physical_plan, ClientContext& context,
    std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> aggregates,
    std::vector<std::unique_ptr<Expression>> groups,
    std::span<const std::unique_ptr<BaseStatistics>> group_stats,
    std::vector<idx_t> required_bits, GroupLimit group_limit,
    idx_t estimated_cardinality);

  //! The groups
  std::vector<std::unique_ptr<Expression>> groups;
  //! The aggregates that have to be computed
  std::vector<std::unique_ptr<Expression>> aggregates;
  //! How many groups the operators above take, and by which key if not just any
  GroupLimit group_limit;

  bool LimitSavesRows(idx_t limit) const;
  void LimitGroups(idx_t limit);
  void LimitGroups(idx_t limit, idx_t column, OrderModifiers order);
  bool StopsAtLimit() const {
    return aggregates.empty() && group_limit.TakesFirstGroups();
  }

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  void SourceFinished(ClientContext& context,
                      GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }

 public:
  // Sink interface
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

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  //! Create a perfect aggregate hash table for this node
  std::unique_ptr<PerfectAggregateHashTable> CreateHT(
    Allocator& allocator, ClientContext& context) const;

  bool IsSink() const override { return true; }
  PipelineSourceConsumption GetSourceConsumption() const override {
    return StopsAtLimit() ? PipelineSourceConsumption::MAY_STOP_EARLY
                          : PipelineSourceConsumption::ALL_INPUT;
  }

  bool ParallelSink() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  bool SinkOrderDependent() const override { return false; }
  bool ResultDependsOnOrder() const override {
    return AggregateObject::AnyDependsOnOrder(aggregates);
  }
  irs::RowUse UsesRows() const override {
    if (ResultDependsOnOrder() || StopsAtLimit()) {
      return irs::RowUse::InOrder;
    }
    return AggregateObject::AllIgnoreRepeats(aggregates)
             ? irs::RowUse::EachOnce
             : irs::RowUse::AnyOrder;
  }

 public:
  //! The group types
  std::vector<LogicalType> group_types;
  //! The payload types
  std::vector<LogicalType> payload_types;
  //! The aggregates to be computed
  std::vector<AggregateObject> aggregate_objects;
  //! The minimum value of each of the groups
  std::vector<Value> group_minima;
  //! The number of bits we need to completely cover each of the groups
  std::vector<idx_t> required_bits;

  reference_map_t<const Expression, size_t> filter_indexes;

 private:
  idx_t Slots() const {
    return idx_t(1) << absl::c_accumulate(required_bits, idx_t(0));
  }
};

}  // namespace duckdb
