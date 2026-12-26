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

#include "iresearch/common/reference_map.hpp"
#include "iresearch/execution/base_aggregate_hashtable.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/planner/group_limit.hpp"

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
    const std::vector<std::unique_ptr<BaseStatistics>>& group_stats,
    std::vector<idx_t> required_bits, idx_t estimated_cardinality);

  //! The groups
  std::vector<std::unique_ptr<Expression>> groups;
  //! The aggregates that have to be computed
  std::vector<std::unique_ptr<Expression>> aggregates;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  std::unique_ptr<LocalSourceState> GetLocalSourceState(
    ExecutionContext& context, GlobalSourceState& gstate) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  void SourceFinished(ClientContext& context,
                      GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }
  bool ParallelSource() const override { return true; }
  OrderPreservationType SourceOrder() const override {
    return OrderPreservationType::NO_ORDER;
  }

 public:
  // Sink interface
  SinkResultType Sink(ExecutionContext& context, DataChunk& chunk,
                      OperatorSinkInput& input) const override;
  SinkCombineResultType Combine(ExecutionContext& context,
                                OperatorSinkCombineInput& input) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  //! Create a perfect aggregate hash table for this node
  std::unique_ptr<PerfectAggregateHashTable> CreateHT(
    Allocator& allocator, ClientContext& context) const;

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  bool SinkOrderDependent() const override { return false; }
  void LimitGroups(GroupLimit limit);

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
  idx_t max_groups = 0;
  idx_t stop_after_groups = 0;
  bool removes_duplicates = false;
  GroupLimit group_limit;

  reference_map_t<const Expression, size_t> filter_indexes;
};

}  // namespace duckdb
