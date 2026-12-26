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

#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/common/types/column/column_data_collection_segment.hpp"
#include "iresearch/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "iresearch/execution/operator/join/physical_delim_join.hpp"
#include "iresearch/execution/operator/set/physical_cte.hpp"
#include "iresearch/logging/log_type.hpp"
#include "iresearch/logging/logger.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/storage/storage_info.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

static idx_t ColumnDataScanBatchCount(idx_t count, idx_t batch_size) {
  return std::max<idx_t>(count / batch_size + (count % batch_size != 0), 1);
}

static idx_t GetColumnDataScanBatchSize(
  ClientContext& context, idx_t collection_count,
  const OperatorPartitionInfo& partition_info) {
  if (context.config.verify_parallelism) {
    return STANDARD_VECTOR_SIZE;
  }
  if (!partition_info.RequiresBatchIndex()) {
    return STANDARD_VECTOR_SIZE;
  }
  idx_t preferred_batch_size = DEFAULT_ROW_GROUP_SIZE;
  if (partition_info.preferred_batch_size.IsValid() &&
      partition_info.preferred_batch_size.GetIndex() > 0) {
    preferred_batch_size = partition_info.preferred_batch_size.GetIndex();
  }
  auto thread_count = std::max<idx_t>(TaskScheduler::QueryThreads(context), 1);
  auto rows_per_thread =
    collection_count / thread_count + (collection_count % thread_count != 0);
  auto parallelism_cap = std::max<idx_t>(STANDARD_VECTOR_SIZE, rows_per_thread);
  return std::min(preferred_batch_size, parallelism_cap);
}

static std::vector<column_t> GenerateColumnDataColumnIds(
  const std::vector<LogicalType>& types) {
  std::vector<column_t> column_ids;
  column_ids.reserve(types.size());
  for (idx_t i = 0; i < types.size(); i++) {
    column_ids.push_back(i);
  }
  return column_ids;
}

PhysicalColumnDataScan::PhysicalColumnDataScan(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  PhysicalOperatorType op_type, idx_t estimated_cardinality,
  optionally_owned_ptr<ColumnDataCollection> collection_p)
  : PhysicalOperator(physical_plan, op_type, std::move(types),
                     estimated_cardinality),
    collection(std::move(collection_p)),
    column_ids(GenerateColumnDataColumnIds(this->types)) {}

PhysicalColumnDataScan::PhysicalColumnDataScan(
  PhysicalPlan& physical_plan, std::vector<LogicalType> types,
  PhysicalOperatorType op_type, idx_t estimated_cardinality,
  optionally_owned_ptr<ColumnDataCollection> collection_p,
  std::vector<column_t> column_ids_p)
  : PhysicalOperator(physical_plan, op_type, std::move(types),
                     estimated_cardinality),
    collection(std::move(collection_p)),
    column_ids(std::move(column_ids_p)) {
  D_ASSERT(this->types.size() == column_ids.size());
}

PhysicalColumnDataScan::PhysicalColumnDataScan(PhysicalPlan& physical_plan,
                                               std::vector<LogicalType> types,
                                               PhysicalOperatorType op_type,
                                               idx_t estimated_cardinality,
                                               TableIndex cte_index)
  : PhysicalOperator(physical_plan, op_type, std::move(types),
                     estimated_cardinality),
    collection(nullptr),
    column_ids(GenerateColumnDataColumnIds(this->types)),
    cte_index(cte_index) {}

class PhysicalColumnDataGlobalScanState : public GlobalSourceState {
 public:
  PhysicalColumnDataGlobalScanState(ClientContext& context,
                                    const ColumnDataCollection& collection,
                                    const std::vector<column_t>& column_ids,
                                    const OperatorPartitionInfo& partition_info)
    : batch_size(GetColumnDataScanBatchSize(context, collection.Count(),
                                            partition_info)),
      max_threads(ColumnDataScanBatchCount(collection.Count(), batch_size)) {
    collection.InitializeScan(global_scan_state, column_ids);
  }

  idx_t MaxThreads() override { return max_threads; }

 public:
  ColumnDataParallelScanState global_scan_state;

  const idx_t batch_size;
  const idx_t max_threads;
  idx_t next_batch_index = 0;
};

struct ColumnDataScanEntry {
  ColumnDataScanEntry(idx_t chunk_index_p, idx_t segment_index_p,
                      idx_t row_index_p)
    : chunk_index(chunk_index_p),
      segment_index(segment_index_p),
      row_index(row_index_p) {}

  idx_t chunk_index;
  idx_t segment_index;
  idx_t row_index;
};

class PhysicalColumnDataLocalScanState : public LocalSourceState {
 public:
  bool AssignTask(const ColumnDataCollection& collection,
                  PhysicalColumnDataGlobalScanState& gstate) {
    entries.clear();
    entry_index = 0;
    batch_index = DConstants::INVALID_INDEX;

    idx_t task_count = 0;
    absl::MutexLock l(gstate.global_scan_state.lock);
    while (task_count < gstate.batch_size) {
      idx_t chunk_index;
      idx_t segment_index;
      idx_t row_index;
      if (!collection.NextScanIndex(gstate.global_scan_state.scan_state,
                                    chunk_index, segment_index, row_index)) {
        break;
      }
      entries.emplace_back(chunk_index, segment_index, row_index);
      task_count +=
        collection.GetSegments()[segment_index]->chunk_data[chunk_index].count;
    }

    if (entries.empty()) {
      return false;
    }
    batch_index = gstate.next_batch_index++;
    return true;
  }

  ColumnDataLocalScanState local_scan_state;
  std::vector<ColumnDataScanEntry> entries;
  idx_t entry_index = 0;
  idx_t batch_index = DConstants::INVALID_INDEX;
};

std::unique_ptr<GlobalSourceState> PhysicalColumnDataScan::GetGlobalSourceState(
  ClientContext& context) const {
  if (!collection) {
    return std::make_unique<GlobalSourceState>();
  }
  return GetGlobalSourceState(context,
                              OperatorPartitionInfo::NoPartitionInfo());
}

std::unique_ptr<GlobalSourceState> PhysicalColumnDataScan::GetGlobalSourceState(
  ClientContext& context, const OperatorPartitionInfo& partition_info) const {
  if (!collection) {
    return std::make_unique<GlobalSourceState>();
  }
  return std::make_unique<PhysicalColumnDataGlobalScanState>(
    context, *collection, column_ids, partition_info);
}

std::unique_ptr<LocalSourceState> PhysicalColumnDataScan::GetLocalSourceState(
  ExecutionContext&, GlobalSourceState&) const {
  return std::make_unique<PhysicalColumnDataLocalScanState>();
}

SourceResultType PhysicalColumnDataScan::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  auto& gstate =
    downCast<PhysicalColumnDataGlobalScanState>(input.global_state);
  auto& lstate = downCast<PhysicalColumnDataLocalScanState>(input.local_state);
  if (lstate.entry_index >= lstate.entries.size() &&
      !lstate.AssignTask(*collection, gstate)) {
    chunk.Reset();
    return SourceResultType::FINISHED;
  }

  auto& entry = lstate.entries[lstate.entry_index++];
  if (column_ids.empty()) {
    chunk.Reset();
    auto& chunk_data = collection->GetSegments()[entry.segment_index]
                         ->chunk_data[entry.chunk_index];
    chunk.SetChildCardinality(chunk_data.count);
  } else {
    collection->ScanAtIndex(gstate.global_scan_state, lstate.local_scan_state,
                            chunk, entry.chunk_index, entry.segment_index,
                            entry.row_index);
  }
  return SourceResultType::HAVE_MORE_OUTPUT;
}

bool PhysicalColumnDataScan::SupportsPartitioning(
  const OperatorPartitionInfo& partition_info) const {
  if (partition_info.RequiresPartitionColumns()) {
    return false;
  }
  if (!partition_info.RequiresBatchIndex()) {
    return false;
  }
  if (type == PhysicalOperatorType::CTE_SCAN && cte_source) {
    return cte_source->SupportsPartitioning(partition_info);
  }
  return type == PhysicalOperatorType::COLUMN_DATA_SCAN ||
         type == PhysicalOperatorType::CTE_SCAN;
}

OperatorPartitionData PhysicalColumnDataScan::GetPartitionData(
  ExecutionContext& context, DataChunk& chunk, GlobalSourceState& gstate,
  LocalSourceState& lstate_p,
  const OperatorPartitionInfo& partition_info) const {
  D_ASSERT(SupportsPartitioning(partition_info));
  auto& lstate = downCast<PhysicalColumnDataLocalScanState>(lstate_p);
  return OperatorPartitionData(lstate.batch_index);
}

ProgressData PhysicalColumnDataScan::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  if (!collection) {
    ProgressData progress;
    progress.SetInvalid();
    return progress;
  }
  auto& state = downCast<PhysicalColumnDataGlobalScanState>(gstate);
  absl::MutexLock guard(state.global_scan_state.lock);
  auto total = std::max<idx_t>(collection->Count(), 1);
  ProgressData progress;
  progress.done = double(
    std::min<idx_t>(state.global_scan_state.scan_state.next_row_index, total));
  progress.total = double(total);
  return progress;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalColumnDataScan::BuildPipelines(Pipeline& current,
                                            MetaPipeline& meta_pipeline) {
  // check if there is any additional action we need to do depending on the type
  auto& state = meta_pipeline.GetState();
  switch (type) {
    case PhysicalOperatorType::DELIM_SCAN: {
      auto entry = state.delim_join_dependencies.find(*this);
      D_ASSERT(entry != state.delim_join_dependencies.end());
      // this chunk scan introduces a dependency to the current pipeline
      // namely a dependency on the duplicate elimination pipeline to finish
      auto delim_dependency = entry->second.get().shared_from_this();
      auto delim_sink = state.GetPipelineSink(*delim_dependency);
      D_ASSERT(delim_sink);
      D_ASSERT(delim_sink->type == PhysicalOperatorType::LEFT_DELIM_JOIN ||
               delim_sink->type == PhysicalOperatorType::RIGHT_DELIM_JOIN);
      auto& delim_join = downCast<PhysicalDelimJoin>(*delim_sink);
      current.AddDependency(delim_dependency);
      state.SetPipelineSource(current,
                              downCast<PhysicalOperator>(delim_join.distinct));
      return;
    }
    case PhysicalOperatorType::CTE_SCAN: {
      if (cte_source) {
        auto entry = state.cte_dependencies.find(*this);
        D_ASSERT(entry != state.cte_dependencies.end());
        auto cte_dependency = entry->second.get().shared_from_this();
        auto cte_sink = state.GetPipelineSink(*cte_dependency);
        D_ASSERT(cte_sink);
        D_ASSERT(cte_sink->type == PhysicalOperatorType::CTE);
        auto& cte = downCast<PhysicalCTE>(*cte_sink);
        auto& source = downCast<PhysicalCTEConsumerSource>(*cte_source);
        // Prefer direct fanout. Buffered exchange is only used when it can
        // avoid full materialization or when the consumer can stop early;
        // otherwise this scan reads the materialized working table.
        auto has_blocking_dependencies = !current.GetDependencies().empty();
        if (cte.CanRegisterDirectConsumer(current) &&
            (!cte.cte_body_has_side_effects || has_blocking_dependencies)) {
          D_ASSERT(collection);
          current.AddDependency(cte_dependency);
          state.AddExternalInputCandidate(current, *this, *cte_source,
                                          cte_dependency, cte,
                                          source.consumer_idx);
          state.SetPipelineSource(current, *this);
          return;
        }
        if (cte.TryRegisterDirectConsumer(current, source.consumer_idx)) {
          DUCKDB_LOG(current.GetClientContext(), PhysicalOperatorLogType, cte,
                     "PhysicalCTE", "SelectConsumer",
                     {{"consumer", absl::StrCat(source.consumer_idx)},
                      {"mode", "DIRECT"}});
          state.SetPipelineSource(current, *cte_source);
          return;
        }
        if (cte.ShouldUseBufferedConsumer(current)) {
          cte.RegisterBufferedConsumer(current, source.consumer_idx);
          current.AddDataflowDependency(cte_dependency);
          D_ASSERT(collection);
          state.AddBufferedConsumer(current, *this, cte_dependency, cte,
                                    source.consumer_idx);
          DUCKDB_LOG(current.GetClientContext(), PhysicalOperatorLogType, cte,
                     "PhysicalCTE", "SelectConsumer",
                     {{"consumer", absl::StrCat(source.consumer_idx)},
                      {"mode", "BUFFERED"}});
          state.SetPipelineSource(current, *cte_source);
          return;
        }
        D_ASSERT(collection);
        cte.RegisterMaterializedConsumer(source.consumer_idx);
        current.AddDependency(cte_dependency);
        DUCKDB_LOG(current.GetClientContext(), PhysicalOperatorLogType, cte,
                   "PhysicalCTE", "SelectConsumer",
                   {{"consumer", absl::StrCat(source.consumer_idx)},
                    {"mode", "MATERIALIZED"}});
        state.SetPipelineSource(current, *this);
        return;
      }
      auto entry = state.cte_dependencies.find(*this);
      D_ASSERT(entry != state.cte_dependencies.end());
      // this chunk scan introduces a dependency to the current pipeline
      // namely a dependency on the CTE pipeline to finish
      auto cte_dependency = entry->second.get().shared_from_this();
      auto cte_sink = state.GetPipelineSink(*cte_dependency);
      (void)cte_sink;
      D_ASSERT(cte_sink);
      D_ASSERT(cte_sink->type == PhysicalOperatorType::CTE);
      current.AddDependency(cte_dependency);
      state.SetPipelineSource(current, *this);
      return;
    }
    case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
    case PhysicalOperatorType::RECURSIVE_CTE_SCAN:
      if (!meta_pipeline.HasRecursiveCTE()) {
        throw InternalException(
          "Recursive CTE scan found without recursive CTE node");
      }
      break;
    default:
      break;
  }
  D_ASSERT(children.empty());
  state.SetPipelineSource(current, *this);
}

InsertionOrderPreservingMap<std::string>
PhysicalColumnDataScan::ParamsToString() const {
  InsertionOrderPreservingMap<std::string> result;
  switch (type) {
    case PhysicalOperatorType::DELIM_SCAN:
      if (delim_index.IsValid()) {
        result["Delim Index"] = absl::StrCat(delim_index.GetIndex());
      }
      break;
    case PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN:
    case PhysicalOperatorType::CTE_SCAN:
    case PhysicalOperatorType::RECURSIVE_CTE_SCAN: {
      result["CTE Index"] = absl::StrCat(cte_index.index);
      break;
    }
    default:
      break;
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
