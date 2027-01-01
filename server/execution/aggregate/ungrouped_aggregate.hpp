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

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "server/execution/aggregate/distinct_aggregate_data.hpp"
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/operator.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! PhysicalUngroupedAggregate is an aggregate operator that can only perform
//! aggregates without any groups
class PhysicalUngroupedAggregate : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::UNGROUPED_AGGREGATE;

 public:
  PhysicalUngroupedAggregate(
    PhysicalPlan& physical_plan, std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> expressions,
    idx_t estimated_cardinality, TupleDataValidityType distinct_validity);

  //! The aggregates that have to be computed
  std::vector<std::unique_ptr<Expression>> aggregates;
  std::unique_ptr<DistinctAggregateData> distinct_data;
  std::unique_ptr<DistinctAggregateCollectionInfo> distinct_collection_info;

 public:
  // Source interface
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;
  ProgressData GetProgress(ClientContext& context,
                           GlobalSourceState& gstate) const override;
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;

  bool IsSource() const override { return true; }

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

  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }
  PipelineExternalInputSupport GetExternalInputSupport() const override {
    return PipelineExternalInputSupport::SUPPORTED;
  }

  bool SinkOrderDependent() const override {
    return AggregateObject::AnyDependsOnOrder(aggregates);
  }

  irs::RowUse UsesRows() const override {
    return !SinkOrderDependent() &&
               AggregateObject::AllIgnoreRepeats(aggregates)
             ? irs::RowUse::EachOnce
             : irs::RowUse::InOrder;
  }

 private:
  //! Finalize the distinct aggregates
  SinkFinalizeType FinalizeDistinct(Pipeline& pipeline, Event& event,
                                    ClientContext& context,
                                    GlobalSinkState& gstate) const;
  //! Combine the distinct aggregates
  void CombineDistinct(ExecutionContext& context,
                       OperatorSinkCombineInput& input) const;
  //! Sink the distinct aggregates
  void SinkDistinct(ExecutionContext& context, DataChunk& chunk,
                    OperatorSinkInput& input) const;
};

}  // namespace duckdb
