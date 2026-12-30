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
#include "server/execution/aggregate/grouped_aggregate_data.hpp"
#include "server/execution/aggregate/radix_partitioned_hashtable.hpp"
#include "server/execution/operator.hpp"
#include "server/parser/group_by_node.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

//! PhysicalPartitionedAggregate is an aggregate operator that can only perform
//! aggregates on data that is partitioned
// by the grouping columns
class PhysicalPartitionedAggregate : public PhysicalOperator {
 public:
  static constexpr const PhysicalOperatorType TYPE =
    PhysicalOperatorType::PARTITIONED_AGGREGATE;

 public:
  PhysicalPartitionedAggregate(
    PhysicalPlan& physical_plan, ClientContext& context,
    std::vector<LogicalType> types,
    std::vector<std::unique_ptr<Expression>> aggregates_p,
    std::vector<std::unique_ptr<Expression>> groups_p,
    std::vector<column_t> partitions_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan,
                       PhysicalOperatorType::PARTITIONED_AGGREGATE,
                       std::move(types), estimated_cardinality),
      partitions(std::move(partitions_p)),
      groups(std::move(groups_p)),
      aggregates(std::move(aggregates_p)) {}

  //! The partitions over which this is grouped
  std::vector<column_t> partitions;
  //! The groups over which the aggregate is partitioned - note that this is
  //! only
  std::vector<std::unique_ptr<Expression>> groups;
  //! The aggregates that have to be computed
  std::vector<std::unique_ptr<Expression>> aggregates;

 public:
  // Source interface
  SourceResultType GetDataInternal(ExecutionContext& context, DataChunk& chunk,
                                   OperatorSourceInput& input) const override;
  std::unique_ptr<GlobalSourceState> GetGlobalSourceState(
    ClientContext& context) const override;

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
  SinkNextBatchType NextBatch(ExecutionContext& context,
                              OperatorSinkNextBatchInput& input) const override;

  std::unique_ptr<LocalSinkState> GetLocalSinkState(
    ExecutionContext& context) const override;
  std::unique_ptr<GlobalSinkState> GetGlobalSinkState(
    ClientContext& context) const override;

  InsertionOrderPreservingMap<std::string> ParamsToString() const override;

  OperatorPartitionInfo RequiredPartitionInfo() const override {
    return OperatorPartitionInfo::PartitionColumns(partitions);
  }
  bool IsSink() const override { return true; }

  bool ParallelSink() const override { return true; }
};

}  // namespace duckdb
