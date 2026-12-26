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

#include "iresearch/execution/operator/aggregate/physical_partitioned_aggregate.hpp"

#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/value_map.hpp"
#include "iresearch/execution/operator/aggregate/ungrouped_aggregate_state.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

PhysicalPartitionedAggregate::PhysicalPartitionedAggregate(
  PhysicalPlan& physical_plan, ClientContext& context,
  std::vector<LogicalType> types,
  std::vector<std::unique_ptr<Expression>> aggregates_p,
  std::vector<std::unique_ptr<Expression>> groups_p,
  std::vector<column_t> partitions_p, idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::PARTITIONED_AGGREGATE,
                     std::move(types), estimated_cardinality),
    partitions(std::move(partitions_p)),
    groups(std::move(groups_p)),
    aggregates(std::move(aggregates_p)),
    aggregate_objects(AggregateObject::CreateShared(aggregates)) {}

OperatorPartitionInfo PhysicalPartitionedAggregate::RequiredPartitionInfo()
  const {
  return OperatorPartitionInfo::PartitionColumns(partitions);
}
//===--------------------------------------------------------------------===//
// Global State
//===--------------------------------------------------------------------===//
class PartitionedAggregateLocalSinkState : public LocalSinkState {
 public:
  PartitionedAggregateLocalSinkState(
    const PhysicalPartitionedAggregate& op,
    const std::vector<LogicalType>& child_types, ExecutionContext& context)
    : execute_state(context.client, op.aggregates, *op.aggregate_objects,
                    child_types) {}

  //! The current partition
  Value current_partition;
  //! The local aggregate state for the current partition
  std::unique_ptr<LocalUngroupedAggregateState> state;
  //! The ungrouped aggregate execute state
  UngroupedAggregateExecuteState execute_state;
};

class PartitionedAggregateGlobalSinkState : public GlobalSinkState {
 public:
  PartitionedAggregateGlobalSinkState(const PhysicalPartitionedAggregate& op,
                                      ClientContext& context)
    : op(op), aggregate_result(BufferAllocator::Get(context), op.types) {}

  absl::Mutex lock;
  const PhysicalPartitionedAggregate& op;
  //! The per-partition aggregate states
  value_map_t<std::unique_ptr<GlobalUngroupedAggregateState>> aggregate_states;
  //! Final aggregate result
  ColumnDataCollection aggregate_result;

  GlobalUngroupedAggregateState& GetOrCreatePartition(ClientContext& context,
                                                      const Value& partition) {
    absl::MutexLock l(lock);
    // find the state that corresponds to this partition and combine
    auto entry = aggregate_states.find(partition);
    if (entry != aggregate_states.end()) {
      return *entry->second;
    }
    // no state yet for this partition - allocate a new one
    auto new_global_state = std::make_unique<GlobalUngroupedAggregateState>(
      BufferAllocator::Get(context), op.aggregate_objects);
    auto& result = *new_global_state;
    aggregate_states.insert(
      std::make_pair(partition, std::move(new_global_state)));
    return result;
  }

  void Combine(ClientContext& context,
               PartitionedAggregateLocalSinkState& lstate) {
    if (!lstate.state) {
      // no aggregate state
      return;
    }
    auto& global_state =
      GetOrCreatePartition(context, lstate.current_partition);
    global_state.combined.Add(std::move(lstate.state->state));
    // clear the local aggregate state
    lstate.state.reset();
  }
};

std::unique_ptr<GlobalSinkState>
PhysicalPartitionedAggregate::GetGlobalSinkState(ClientContext& context) const {
  return std::make_unique<PartitionedAggregateGlobalSinkState>(*this, context);
}

//===--------------------------------------------------------------------===//
// Local State
//===--------------------------------------------------------------------===//

std::unique_ptr<LocalSinkState> PhysicalPartitionedAggregate::GetLocalSinkState(
  ExecutionContext& context) const {
  D_ASSERT(sink_state);
  return std::make_unique<PartitionedAggregateLocalSinkState>(
    *this, children[0].get().GetTypes(), context);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalPartitionedAggregate::Sink(
  ExecutionContext& context, DataChunk& chunk, OperatorSinkInput& input) const {
  auto& gstate =
    downCast<PartitionedAggregateGlobalSinkState>(input.global_state);
  auto& lstate =
    downCast<PartitionedAggregateLocalSinkState>(input.local_state);
  if (!lstate.state) {
    // the local state is not yet initialized for this partition
    // initialize the partition
    child_list_t<Value> partition_values;
    for (idx_t partition_idx = 0; partition_idx < groups.size();
         partition_idx++) {
      auto& partition =
        input.local_state.partition_info.partition_data[partition_idx];
      D_ASSERT(Value::NotDistinctFrom(partition.min_val, partition.max_val));
      partition_values.emplace_back(absl::StrCat(partition_idx),
                                    partition.min_val);
    }
    lstate.current_partition = Value::STRUCT(std::move(partition_values));

    // initialize the state
    auto& global_aggregate_state =
      gstate.GetOrCreatePartition(context.client, lstate.current_partition);
    lstate.state =
      std::make_unique<LocalUngroupedAggregateState>(global_aggregate_state);
  }

  // perform the aggregation
  lstate.execute_state.Sink(*lstate.state, chunk);
  return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Next Batch
//===--------------------------------------------------------------------===//
SinkNextBatchType PhysicalPartitionedAggregate::NextBatch(
  ExecutionContext& context, OperatorSinkNextBatchInput& input) const {
  // flush the local state
  auto& gstate =
    downCast<PartitionedAggregateGlobalSinkState>(input.global_state);
  auto& lstate =
    downCast<PartitionedAggregateLocalSinkState>(input.local_state);

  // finalize and reset the current state (if any)
  gstate.Combine(context.client, lstate);
  return SinkNextBatchType::READY;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalPartitionedAggregate::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  auto& gstate =
    downCast<PartitionedAggregateGlobalSinkState>(input.global_state);
  auto& lstate =
    downCast<PartitionedAggregateLocalSinkState>(input.local_state);
  gstate.Combine(context.client, lstate);
  return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PhysicalPartitionedAggregate::Finalize(
  Pipeline& pipeline, Event& event, ClientContext& context,
  OperatorSinkFinalizeInput& input) const {
  auto& gstate =
    downCast<PartitionedAggregateGlobalSinkState>(input.global_state);
  ColumnDataAppendState append_state;
  gstate.aggregate_result.InitializeAppend(append_state);
  // finalize each of the partitions and append to a ColumnDataCollection
  DataChunk chunk;
  chunk.Initialize(context, types);
  for (auto& entry : gstate.aggregate_states) {
    chunk.Reset();
    // reference the partitions
    auto& partitions = StructValue::GetChildren(entry.first);
    for (idx_t partition_idx = 0; partition_idx < partitions.size();
         partition_idx++) {
      chunk.data[partition_idx].Reference(partitions[partition_idx],
                                          count_t(1));
    }
    // finalize the aggregates
    entry.second->Finalize(chunk, partitions.size());

    // append to the CDC
    gstate.aggregate_result.Append(append_state, chunk);
  }
  return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class PartitionedAggregateGlobalSourceState : public GlobalSourceState {
 public:
  explicit PartitionedAggregateGlobalSourceState(
    PartitionedAggregateGlobalSinkState& gstate) {
    gstate.aggregate_result.InitializeScan(scan_state);
  }

  ColumnDataScanState scan_state;

  idx_t MaxThreads() override { return 1; }
};

std::unique_ptr<GlobalSourceState>
PhysicalPartitionedAggregate::GetGlobalSourceState(
  ClientContext& context) const {
  auto& gstate = downCast<PartitionedAggregateGlobalSinkState>(*sink_state);
  return std::make_unique<PartitionedAggregateGlobalSourceState>(gstate);
}

SourceResultType PhysicalPartitionedAggregate::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate = downCast<PartitionedAggregateGlobalSinkState>(*sink_state);
  auto& gsource =
    downCast<PartitionedAggregateGlobalSourceState>(input.global_state);
  gstate.aggregate_result.Scan(gsource.scan_state, chunk);
  return chunk.size() == 0 ? SourceResultType::FINISHED
                           : SourceResultType::HAVE_MORE_OUTPUT;
}

//===--------------------------------------------------------------------===//
// ParamsToString
//===--------------------------------------------------------------------===//
InsertionOrderPreservingMap<std::string>
PhysicalPartitionedAggregate::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  result["Groups"] = absl::StrJoin(groups, "\n", ExpressionNameFormatter());
  result["Aggregates"] =
    absl::StrJoin(aggregates, "\n", AggregateNameFormatter());
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
