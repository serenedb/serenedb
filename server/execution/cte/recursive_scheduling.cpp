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

#include "server/execution/cte/recursive_scheduling.hpp"

#include <absl/strings/str_cat.h>

#include <bit>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/cte/cte.hpp"
#include "server/execution/cte/recursive.hpp"
#include "server/execution/cte/recursive_state.hpp"
#include "server/execution/join/blockwise_nl_join.hpp"
#include "server/execution/join/hash_join.hpp"
#include "server/execution/join/nested_loop_join.hpp"
#include "server/execution/join/recursive_cte_key_join.hpp"
#include "server/execution/pipeline/base_event.hpp"
#include "server/execution/pipeline/event.hpp"
#include "server/execution/pipeline/finish_event.hpp"
#include "server/execution/pipeline/meta_pipeline.hpp"
#include "server/execution/pipeline/pipeline.hpp"
#include "server/execution/pipeline/pipeline_executor.hpp"
#include "server/execution/pipeline/prepare_finish_event.hpp"
#include "server/execution/scan/column_data_scan.hpp"
#include "server/session/log_types.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Recursive CTE Task and Event for optimized execution
//===--------------------------------------------------------------------===//
//
// The normal pipeline scheduler is optimized for one-shot query execution:
// build the query-wide event graph, allocate PipelineExecutors/tasks, run the
// pipelines once, then tear that runtime state down. Recursive CTEs repeatedly
// re-enter the recursive member, often with tiny frontiers, so paying that
// setup/teardown cost every iteration quickly dominates the actual data
// processing.
//
// The helpers below keep the same pipeline/finalize semantics, but split out a
// recursive-specific runtime that can reset and reuse executors, selected
// operator state, and the recursive dependency topology across iterations.

void RecursiveCTEEpochProgress::Reset() {
  auto event_buffer = std::move(events);
  event_buffer.clear();
  *this = RecursiveCTEEpochProgress();
  events = std::move(event_buffer);
}

void RecursiveCTEMetricDistribution::Add(idx_t value) {
  const auto bucket = NumericCast<idx_t>(std::bit_width(value));
  D_ASSERT(bucket < buckets.size());
  buckets[bucket]++;
  count++;
  maximum = std::max(maximum, value);
}

idx_t RecursiveCTEMetricDistribution::MedianUpperBound() const {
  if (count == 0) {
    return 0;
  }
  const auto target = count / 2 + count % 2;
  idx_t cumulative = 0;
  for (idx_t bucket = 0; bucket < buckets.size(); bucket++) {
    cumulative += buckets[bucket];
    if (cumulative < target) {
      continue;
    }
    if (bucket == 0) {
      return 0;
    }
    if (bucket == BIT_COUNT) {
      return ~idx_t(0);
    }
    return (idx_t(1) << bucket) - 1;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                  ERR_MSG("Recursive CTE metric distribution is inconsistent"));
}

void RecursiveCTEEpochMetrics::Record(idx_t frontier_rows_p, idx_t workers_p,
                                      idx_t tasks_p, idx_t elapsed_us_p,
                                      idx_t frontier_storage_bytes,
                                      idx_t frontier_allocation_bytes) {
  frontier_rows.Add(frontier_rows_p);
  workers.Add(workers_p);
  tasks.Add(tasks_p);
  elapsed_us.Add(elapsed_us_p);
  frontier_storage_byte_epochs += frontier_storage_bytes;
  peak_frontier_storage_bytes =
    std::max(peak_frontier_storage_bytes, frontier_storage_bytes);
  frontier_allocation_byte_epochs += frontier_allocation_bytes;
  peak_frontier_allocation_bytes =
    std::max(peak_frontier_allocation_bytes, frontier_allocation_bytes);
}

void RecursiveCTEEpochMetrics::RecordDirectProbeLookup(idx_t elapsed_ns) {
  direct_probe_lookup_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordDirectProbeKeyGather(idx_t elapsed_ns) {
  direct_probe_key_gather_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordDirectProbePayloadFinalize(
  idx_t elapsed_ns) {
  direct_probe_payload_finalize_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordKeyedHashCommit(idx_t elapsed_ns) {
  keyed_hash_commit_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordKeyPreaggregationClassification(
  idx_t elapsed_ns) {
  key_preaggregation_classification_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordKeyPreaggregation(idx_t candidate_rows,
                                                       idx_t groups,
                                                       idx_t elapsed_ns) {
  D_ASSERT(groups <= candidate_rows);
  key_preaggregation_candidate_rows.fetch_add(candidate_rows);
  key_preaggregation_groups.fetch_add(groups);
  key_preaggregation_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordKeyPreaggregationCombine(
  idx_t elapsed_ns) {
  key_preaggregation_combine_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordLocalKeyPreaggregationClassification(
  idx_t elapsed_ns) {
  local_key_preaggregation_classification_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordLocalKeyPreaggregation(
  idx_t candidate_rows, idx_t groups, idx_t elapsed_ns) {
  D_ASSERT(groups <= candidate_rows);
  local_key_preaggregation_candidate_rows.fetch_add(candidate_rows);
  local_key_preaggregation_groups.fetch_add(groups);
  local_key_preaggregation_states.fetch_add(1);
  local_key_preaggregation_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordLocalKeyPreaggregationResidual(
  idx_t candidate_rows) {
  local_key_preaggregation_residual_rows.fetch_add(candidate_rows);
}

void RecursiveCTEEpochMetrics::RecordPartialIndexMaintenance(idx_t elapsed_ns) {
  partial_index_maintenance_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordKeyDelta(idx_t candidate_rows,
                                              idx_t touched_keys,
                                              idx_t new_keys,
                                              idx_t changed_keys,
                                              idx_t elapsed_ns) {
  D_ASSERT(new_keys + changed_keys <= touched_keys);
  key_delta_work_ns.fetch_add(elapsed_ns);
  key_delta_candidate_rows.fetch_add(candidate_rows);
  key_delta_touched_keys.fetch_add(touched_keys);
  key_delta_new_keys.fetch_add(new_keys);
  key_delta_changed_keys.fetch_add(changed_keys);
  key_delta_unchanged_keys.fetch_add(touched_keys - new_keys - changed_keys);
}

void RecursiveCTEEpochMetrics::RecordRecurringScan(idx_t elapsed_ns) {
  recurring_scan_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordFinalStateDrain(idx_t elapsed_ns) {
  final_state_drain_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordDistinctGrouping(idx_t candidate_rows,
                                                      idx_t inserted_rows,
                                                      idx_t elapsed_ns) {
  D_ASSERT(inserted_rows <= candidate_rows);
  distinct_candidate_rows.fetch_add(candidate_rows);
  distinct_inserted_rows.fetch_add(inserted_rows);
  distinct_grouping_work_ns.fetch_add(elapsed_ns);
}

void RecursiveCTEEpochMetrics::RecordPipelineWorkers(idx_t workers) {
  max_pipeline_workers.fetch_max(workers);
}

void RecursiveCTEEpochMetrics::RecordPipelineExecution(
  RecursiveCTEPipelineMetricType metric_type, idx_t elapsed_ns) {
  switch (metric_type) {
    case RecursiveCTEPipelineMetricType::RECURSIVE:
      recursive_pipeline_execute_work_ns.fetch_add(elapsed_ns);
      break;
    case RecursiveCTEPipelineMetricType::INVARIANT_BUILD:
      invariant_build_execute_work_ns.fetch_add(elapsed_ns);
      break;
    case RecursiveCTEPipelineMetricType::INVARIANT_CTE_MATERIALIZATION:
      invariant_cte_materialization_execute_work_ns.fetch_add(elapsed_ns);
      break;
  }
}

RecursiveCTEMetrics::RecursiveCTEMetrics(ClientContext& context,
                                         const PhysicalRecursiveCTE& op_p)
  : logger(context.logger),
    enabled(logger && logger->ShouldLog(PhysicalOperatorLogType::NAME,
                                        PhysicalOperatorLogType::LEVEL)) {
  if (enabled) {
    identity = std::make_unique<RecursiveCTELogIdentity>(
      op_p.type, op_p.NextMetricsInvocation());
    for (const auto& entry : op_p.ParamsToString()) {
      identity->operator_parameters.emplace_back(entry.first, entry.second);
    }
    for (auto& projection : op_p.keyed.state_projections) {
      state_projected_payloads += projection.IsValid() ? 1 : 0;
    }
  }
}

void RecursiveCTEMetrics::RecordTasks(idx_t count) {
  scheduled_tasks.fetch_add(count);
}

idx_t RecursiveCTEMetrics::TaskCount() const { return scheduled_tasks.load(); }

void RecursiveCTEMetrics::RecordEpoch(idx_t workers, idx_t elapsed_us_p,
                                      idx_t frontier_rows_p,
                                      idx_t frontier_chunks_p,
                                      idx_t scheduler_input_rows_p) {
  epochs++;
  scheduled_workers += workers;
  elapsed_us += elapsed_us_p;
  frontier_rows += frontier_rows_p;
  frontier_chunks += frontier_chunks_p;
  scheduler_input_rows += scheduler_input_rows_p;
}

void RecursiveCTEMetrics::RecordSink(idx_t wait_ns, idx_t work_ns, idx_t rows) {
  sink_wait_ns.fetch_add(wait_ns);
  sink_work_ns.fetch_add(work_ns);
  sink_rows.fetch_add(rows);
  sink_calls.fetch_add(1);
}

void RecursiveCTEMetrics::RecordHashRows(idx_t rows) {
  hash_rows.fetch_add(rows);
}

void RecursiveCTEMetrics::RecordRecurringScanRows(idx_t rows) {
  recurring_scan_rows.fetch_add(rows);
}

void RecursiveCTEMetrics::RecordDirectProbeRows(idx_t rows) {
  direct_probe_rows.fetch_add(rows);
}

void RecursiveCTEMetrics::RecordDirectProbeMatches(idx_t rows) {
  direct_probe_matches.fetch_add(rows);
}

void RecursiveCTEMetrics::RecordPartialProbeChainVisits(idx_t count) {
  partial_probe_chain_visits.fetch_add(count);
}

void RecursiveCTEMetrics::RecordPartialIndexBuild(idx_t elapsed_us_p) {
  partial_index_build_us += elapsed_us_p;
}

void RecursiveCTEMetrics::RecordFinalStateRows(idx_t rows) {
  final_state_rows += rows;
}

void RecursiveCTEMetrics::RecordRetainedBuild() { retained_build_executions++; }

void RecursiveCTEMetrics::RecordRetainedCTEMaterialization() {
  retained_cte_materializations++;
}

void RecursiveCTEMetrics::RecordRetainedCTEReuse() { retained_cte_reuses++; }

void RecursiveCTEMetrics::LogDistinctPromotion(idx_t partitions,
                                               idx_t migrated_rows,
                                               idx_t elapsed_us_p) const {
  if (!enabled) {
    return;
  }
  D_ASSERT(identity);
  DUCKDB_LOG(logger, PhysicalOperatorLogType, identity->operator_type,
             identity->operator_parameters, "PhysicalRecursiveCTE",
             "DistinctPromoted",
             {{"invocation_id", absl::StrCat(identity->invocation_id)},
              {"partitions", absl::StrCat(partitions)},
              {"migrated_rows", absl::StrCat(migrated_rows)},
              {"elapsed_us", absl::StrCat(elapsed_us_p)}});
}

void RecursiveCTEMetrics::Log(
  std::span<const std::unique_ptr<RecursiveCTEPartialKeyIndex>>
    partial_key_indexes) const {
  if (!enabled) {
    return;
  }
  D_ASSERT(identity);
  idx_t partial_index_rows = 0;
  idx_t partial_index_bytes = 0;
  for (auto& index : partial_key_indexes) {
    partial_index_rows += index->Count();
    partial_index_bytes += index->SizeInBytes();
  }
  DUCKDB_LOG(
    logger, PhysicalOperatorLogType, identity->operator_type,
    identity->operator_parameters, "PhysicalRecursiveCTE", "RuntimeMetrics",
    {{"invocation_id", absl::StrCat(identity->invocation_id)},
     {"epochs", absl::StrCat(epochs)},
     {"scheduled_workers", absl::StrCat(scheduled_workers)},
     {"scheduled_tasks", absl::StrCat(scheduled_tasks.load())},
     {"elapsed_us", absl::StrCat(elapsed_us)},
     {"frontier_rows", absl::StrCat(frontier_rows)},
     {"frontier_chunks", absl::StrCat(frontier_chunks)},
     {"scheduler_input_rows", absl::StrCat(scheduler_input_rows)},
     {"sink_lock_wait_ns", absl::StrCat(sink_wait_ns.load())},
     {"sink_lock_work_ns", absl::StrCat(sink_work_ns.load())},
     {"sink_lock_rows", absl::StrCat(sink_rows.load())},
     {"sink_lock_calls", absl::StrCat(sink_calls.load())},
     {"hash_rows", absl::StrCat(hash_rows.load())},
     {"recurring_scan_rows", absl::StrCat(recurring_scan_rows.load())},
     {"direct_probe_rows", absl::StrCat(direct_probe_rows.load())},
     {"direct_probe_matches", absl::StrCat(direct_probe_matches.load())},
     {"partial_probe_chain_visits",
      absl::StrCat(partial_probe_chain_visits.load())},
     {"partial_index_build_us", absl::StrCat(partial_index_build_us)},
     {"partial_index_rows", absl::StrCat(partial_index_rows)},
     {"partial_index_bytes", absl::StrCat(partial_index_bytes)},
     {"final_state_rows", absl::StrCat(final_state_rows)},
     {"retained_build_executions", absl::StrCat(retained_build_executions)},
     {"retained_cte_materializations",
      absl::StrCat(retained_cte_materializations)},
     {"retained_cte_reuses", absl::StrCat(retained_cte_reuses)},
     {"state_projected_payloads", absl::StrCat(state_projected_payloads)}});
}

void RecursiveCTEMetrics::LogEpochSummary(
  const RecursiveCTEEpochMetrics& epoch_metrics) const {
  if (!enabled) {
    return;
  }
  D_ASSERT(identity);
  const auto distinct_candidate_rows =
    epoch_metrics.distinct_candidate_rows.load();
  const auto distinct_inserted_rows =
    epoch_metrics.distinct_inserted_rows.load();
  D_ASSERT(distinct_inserted_rows <= distinct_candidate_rows);
  DUCKDB_LOG(
    logger, PhysicalOperatorLogType, identity->operator_type,
    identity->operator_parameters, "PhysicalRecursiveCTE", "EpochSummary",
    {{"invocation_id", absl::StrCat(identity->invocation_id)},
     {"epochs", absl::StrCat(epoch_metrics.frontier_rows.count)},
     {"frontier_rows_p50_upper_bound",
      absl::StrCat(epoch_metrics.frontier_rows.MedianUpperBound())},
     {"frontier_rows_max", absl::StrCat(epoch_metrics.frontier_rows.maximum)},
     {"workers_p50_upper_bound",
      absl::StrCat(epoch_metrics.workers.MedianUpperBound())},
     {"workers_max", absl::StrCat(epoch_metrics.workers.maximum)},
     {"max_pipeline_workers",
      absl::StrCat(epoch_metrics.max_pipeline_workers.load())},
     {"tasks_p50_upper_bound",
      absl::StrCat(epoch_metrics.tasks.MedianUpperBound())},
     {"tasks_max", absl::StrCat(epoch_metrics.tasks.maximum)},
     {"elapsed_us_p50_upper_bound",
      absl::StrCat(epoch_metrics.elapsed_us.MedianUpperBound())},
     {"elapsed_us_max", absl::StrCat(epoch_metrics.elapsed_us.maximum)},
     {"frontier_storage_byte_epochs",
      absl::StrCat(epoch_metrics.frontier_storage_byte_epochs)},
     {"peak_frontier_storage_bytes",
      absl::StrCat(epoch_metrics.peak_frontier_storage_bytes)},
     {"frontier_allocation_byte_epochs",
      absl::StrCat(epoch_metrics.frontier_allocation_byte_epochs)},
     {"peak_frontier_allocation_bytes",
      absl::StrCat(epoch_metrics.peak_frontier_allocation_bytes)},
     {"direct_probe_lookup_work_ns",
      absl::StrCat(epoch_metrics.direct_probe_lookup_work_ns.load())},
     {"direct_probe_key_gather_work_ns",
      absl::StrCat(epoch_metrics.direct_probe_key_gather_work_ns.load())},
     {"direct_probe_payload_finalize_work_ns",
      absl::StrCat(epoch_metrics.direct_probe_payload_finalize_work_ns.load())},
     {"keyed_hash_commit_work_ns",
      absl::StrCat(epoch_metrics.keyed_hash_commit_work_ns.load())},
     {"key_preaggregation_classification_work_ns",
      absl::StrCat(
        epoch_metrics.key_preaggregation_classification_work_ns.load())},
     {"key_preaggregation_work_ns",
      absl::StrCat(epoch_metrics.key_preaggregation_work_ns.load())},
     {"key_preaggregation_combine_work_ns",
      absl::StrCat(epoch_metrics.key_preaggregation_combine_work_ns.load())},
     {"key_preaggregation_candidate_rows",
      absl::StrCat(epoch_metrics.key_preaggregation_candidate_rows.load())},
     {"key_preaggregation_groups",
      absl::StrCat(epoch_metrics.key_preaggregation_groups.load())},
     {"local_key_preaggregation_classification_work_ns",
      absl::StrCat(
        epoch_metrics.local_key_preaggregation_classification_work_ns.load())},
     {"local_key_preaggregation_work_ns",
      absl::StrCat(epoch_metrics.local_key_preaggregation_work_ns.load())},
     {"local_key_preaggregation_candidate_rows",
      absl::StrCat(
        epoch_metrics.local_key_preaggregation_candidate_rows.load())},
     {"local_key_preaggregation_groups",
      absl::StrCat(epoch_metrics.local_key_preaggregation_groups.load())},
     {"local_key_preaggregation_states",
      absl::StrCat(epoch_metrics.local_key_preaggregation_states.load())},
     {"local_key_preaggregation_residual_rows",
      absl::StrCat(
        epoch_metrics.local_key_preaggregation_residual_rows.load())},
     {"partial_index_maintenance_work_ns",
      absl::StrCat(epoch_metrics.partial_index_maintenance_work_ns.load())},
     {"key_delta_work_ns",
      absl::StrCat(epoch_metrics.key_delta_work_ns.load())},
     {"key_delta_candidate_rows",
      absl::StrCat(epoch_metrics.key_delta_candidate_rows.load())},
     {"key_delta_touched_keys",
      absl::StrCat(epoch_metrics.key_delta_touched_keys.load())},
     {"key_delta_new_keys",
      absl::StrCat(epoch_metrics.key_delta_new_keys.load())},
     {"key_delta_changed_keys",
      absl::StrCat(epoch_metrics.key_delta_changed_keys.load())},
     {"key_delta_unchanged_keys",
      absl::StrCat(epoch_metrics.key_delta_unchanged_keys.load())},
     {"recurring_scan_work_ns",
      absl::StrCat(epoch_metrics.recurring_scan_work_ns.load())},
     {"final_state_drain_work_ns",
      absl::StrCat(epoch_metrics.final_state_drain_work_ns.load())},
     {"distinct_grouping_work_ns",
      absl::StrCat(epoch_metrics.distinct_grouping_work_ns.load())},
     {"distinct_candidate_rows", absl::StrCat(distinct_candidate_rows)},
     {"distinct_inserted_rows", absl::StrCat(distinct_inserted_rows)},
     {"distinct_duplicate_rows",
      absl::StrCat(distinct_candidate_rows - distinct_inserted_rows)},
     {"recursive_pipeline_execute_work_ns",
      absl::StrCat(epoch_metrics.recursive_pipeline_execute_work_ns.load())},
     {"invariant_build_execute_work_ns",
      absl::StrCat(epoch_metrics.invariant_build_execute_work_ns.load())},
     {"invariant_cte_materialization_execute_work_ns",
      absl::StrCat(
        epoch_metrics.invariant_cte_materialization_execute_work_ns.load())}});
}

RecursiveCTESchedulerState::RecursiveCTESchedulerState(
  std::shared_ptr<RecursiveExecutorPool> executor_pool_p,
  bool allow_executor_reuse_p)
  : executor_pool(std::move(executor_pool_p)),
    allow_executor_reuse(allow_executor_reuse_p) {}

RecursiveCTESchedulerState::~RecursiveCTESchedulerState() { ClearExecutors(); }

void RecursiveCTESchedulerState::InitializeInlinePlan(
  const RecursiveCTEPipelineSchedulePlan& plan) {
  remaining_schedule_dependencies.clear();
  remaining_schedule_dependencies.reserve(plan.stages.size());
  ready_schedule_stages.clear();
  ready_schedule_stages.reserve(plan.stages.size());
  for (idx_t stage_idx = 0; stage_idx < plan.stages.size(); stage_idx++) {
    auto dependency_count = plan.stages[stage_idx].dependency_count;
    remaining_schedule_dependencies.push_back(dependency_count);
    if (dependency_count == 0) {
      ready_schedule_stages.push_back(stage_idx);
    }
  }
}

idx_t RecursiveCTESchedulerState::ReadyStageCount() const {
  return ready_schedule_stages.size();
}

idx_t RecursiveCTESchedulerState::ReadyStage(idx_t index) const {
  return ready_schedule_stages[index];
}

void RecursiveCTESchedulerState::CompleteInlineStage(
  const RecursiveCTEPipelineSchedulePlan& plan, idx_t stage_idx) {
  for (auto dependent_stage : plan.stages[stage_idx].dependents) {
    auto& remaining = remaining_schedule_dependencies[dependent_stage];
    if (remaining == 0) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Recursive inline schedule dependency underflow"));
    }
    remaining--;
    if (remaining == 0) {
      ready_schedule_stages.push_back(dependent_stage);
    }
  }
}

void RecursiveCTESchedulerState::PrepareExecutorEntry(Pipeline& pipeline) {
  cached_executors.emplace(std::reference_wrapper<Pipeline>(pipeline),
                           std::vector<std::unique_ptr<PipelineExecutor>>());
}

void RecursiveCTESchedulerState::PrepareExecutors(Pipeline& pipeline,
                                                  idx_t max_threads) {
  // Recursive CTEs re-enter pipelines repeatedly, so retain executors locally
  // and recycle them across states.
  auto entry = cached_executors.find(pipeline);
  if (entry == cached_executors.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing recursive pipeline executor cache entry"));
  }
  auto& executors = entry->second;
  if (executors.size() >= max_threads) {
    return;
  }
  if (!allow_executor_reuse) {
    while (executors.size() < max_threads) {
      executors.push_back(std::make_unique<PipelineExecutor>(
        pipeline.GetClientContext(), pipeline));
    }
    return;
  }
  D_ASSERT(executor_pool);
  absl::MutexLock pool_guard(executor_pool->lock);
  auto pool_entry = executor_pool->executors.find(pipeline);
  if (pool_entry == executor_pool->executors.end()) {
    pool_entry = executor_pool->executors
                   .emplace(std::reference_wrapper<Pipeline>(pipeline),
                            std::vector<std::unique_ptr<PipelineExecutor>>())
                   .first;
  }
  auto& shared_executors = pool_entry->second;
  while (executors.size() < max_threads) {
    if (!shared_executors.empty()) {
      executors.push_back(std::move(shared_executors.back()));
      shared_executors.pop_back();
    } else {
      executors.push_back(std::make_unique<PipelineExecutor>(
        pipeline.GetClientContext(), pipeline));
    }
  }
}

std::vector<std::unique_ptr<PipelineExecutor>>&
RecursiveCTESchedulerState::GetExecutors(Pipeline& pipeline) {
  auto entry = cached_executors.find(pipeline);
  if (entry == cached_executors.end()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Missing recursive pipeline executor cache entry"));
  }
  return entry->second;
}

bool RecursiveCTESchedulerState::HasExecutorEntries() const {
  return !cached_executors.empty();
}

void RecursiveCTESchedulerState::ClearExecutors() {
  if (cached_executors.empty()) {
    return;
  }
  if (!allow_executor_reuse) {
    cached_executors.clear();
    return;
  }
  D_ASSERT(executor_pool);
  absl::MutexLock pool_guard(executor_pool->lock);
  for (auto& entry : cached_executors) {
    auto pool_entry = executor_pool->executors.find(entry.first.get());
    if (pool_entry == executor_pool->executors.end()) {
      pool_entry = executor_pool->executors
                     .emplace(entry.first,
                              std::vector<std::unique_ptr<PipelineExecutor>>())
                     .first;
    }
    auto& shared_executors = pool_entry->second;
    for (auto& executor : entry.second) {
      shared_executors.push_back(std::move(executor));
    }
  }
  cached_executors.clear();
}

static idx_t GetRecursivePipelineMaxThreads(Pipeline& pipeline,
                                            idx_t worker_limit) {
  if (worker_limit <= 1) {
    return 1;
  }
  return std::min(std::max<idx_t>(pipeline.GetMaxThreads(), 1), worker_limit);
}

static idx_t GetRecursiveStageWorkerLimit(
  const RecursiveCTEScheduleStage& stage,
  const RecursiveCTEParallelism& parallelism, idx_t configured_threads) {
  return stage.has_independent_work
           ? configured_threads
           : parallelism.WorkerCount(stage.has_source_tasks);
}

void ResetRecursiveSinks(const RecursiveCTEPipelineSchedulePlan& plan,
                         const RecursiveCTEParallelism& parallelism,
                         idx_t configured_threads) {
  const auto worker_limit = [&](idx_t stage_idx) {
    return GetRecursiveStageWorkerLimit(plan.stages[stage_idx], parallelism,
                                        configured_threads);
  };
  for (auto& sink : plan.sinks) {
    idx_t thread_count = 0;
    for (idx_t i = 0; i < sink.execute_stages.size(); i++) {
      auto concurrent_threads = worker_limit(sink.execute_stages[i]);
      for (auto stage_idx : sink.concurrent_stages[i]) {
        concurrent_threads += worker_limit(stage_idx);
      }
      thread_count = std::max(thread_count, concurrent_threads);
    }
    sink.pipeline.get().ResetSinkForReschedule(
      std::min(thread_count, configured_threads));
  }
}

static void FitSinkToScheduledWorkers(Pipeline& pipeline,
                                      bool sole_sink_producer,
                                      idx_t worker_limit, idx_t max_threads) {
  if (sole_sink_producer && max_threads < worker_limit) {
    pipeline.GetSink()->sink_state->AdjustRescheduledWorkers(
      pipeline.GetClientContext(), max_threads);
  }
}

template<bool COLLECT_METRICS>
struct RecursiveCTETaskMetrics {
  RecursiveCTETaskMetrics(const RecursiveSchedulingContext&,
                          RecursiveCTEPipelineMetricType) {}
};

template<>
struct RecursiveCTETaskMetrics<true> {
  RecursiveCTETaskMetrics(const RecursiveSchedulingContext& context_p,
                          RecursiveCTEPipelineMetricType metric_type_p)
    : epoch_metrics(*context_p.epoch_metrics), metric_type(metric_type_p) {}

  RecursiveCTEEpochMetrics& epoch_metrics;
  RecursiveCTEPipelineMetricType metric_type;
};

//! A task that executes a cached PipelineExecutor
template<bool COLLECT_METRICS>
class RecursiveCTETask : public ExecutorTask,
                         private RecursiveCTETaskMetrics<COLLECT_METRICS> {
 public:
  RecursiveCTETask(Pipeline& pipeline_p, std::shared_ptr<Event> event_p,
                   PipelineExecutor& executor_p,
                   const RecursiveSchedulingContext& context_p,
                   RecursiveCTEPipelineMetricType metric_type_p)
    : ExecutorTask(pipeline_p.executor, std::move(event_p)),
      RecursiveCTETaskMetrics<COLLECT_METRICS>(context_p, metric_type_p),
      pipeline(pipeline_p),
      pipeline_executor(executor_p) {}

  Pipeline& pipeline;
  PipelineExecutor& pipeline_executor;

  TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
    SDB_IF_FAILURE("recursive_cte_task_lost") {
      return TaskExecutionResult::TASK_FINISHED;
    }
    pipeline_executor.SetTaskForInterrupts(shared_from_this());
    const auto execute_start =
      COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
    const auto result = pipeline_executor.Execute(mode);
    if constexpr (COLLECT_METRICS) {
      this->epoch_metrics.RecordPipelineExecution(
        this->metric_type, NumericCast<idx_t>(execute_start.ElapsedNanos()));
    }
    switch (result) {
      case PipelineExecuteResult::NOT_FINISHED:
        if (mode != TaskExecutionMode::PROCESS_PARTIAL) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INTERNAL_ERROR),
            ERR_MSG("Execute without limit should not return NOT_FINISHED"));
        }
        return TaskExecutionResult::TASK_NOT_FINISHED;
      case PipelineExecuteResult::INTERRUPTED:
        return TaskExecutionResult::TASK_BLOCKED;
      case PipelineExecuteResult::FINISHED:
        break;
    }

    event->FinishTask();
    return TaskExecutionResult::TASK_FINISHED;
  }
};

//! Recursive execute event.
//! We still use BasePipelineEvent for dependency tracking and task bookkeeping,
//! but the stock pipeline scheduling path is too expensive here: it assumes a
//! one-shot execution, creates fresh PipelineExecutors/tasks every time, and
//! resets shared pipeline state immediately before launch. Recursive CTEs need
//! the same dependency semantics while reusing cached PipelineExecutors.
class RecursiveCTEPipelineEvent : public BasePipelineEvent {
 public:
  RecursiveCTEPipelineEvent(std::shared_ptr<Pipeline> pipeline_p,
                            const RecursiveSchedulingContext& context_p,
                            idx_t worker_limit_p,
                            const RecursiveCTEScheduleStage& stage)
    : BasePipelineEvent(std::move(pipeline_p)),
      context(context_p),
      worker_limit(worker_limit_p),
      metric_type(stage.metric_type),
      sole_sink_producer(stage.sole_sink_producer) {}

  void Schedule() override {
    pipeline->InitializeOperatorState();
    pipeline->ResetSourceForReschedule();
    SchedulePrepared(GetRecursivePipelineMaxThreads(*pipeline, worker_limit));
  }

  void SchedulePrepared(idx_t max_threads) {
    D_ASSERT(max_threads > 0);
    D_ASSERT(max_threads <= worker_limit);
    if (context.metrics) {
      context.metrics->RecordTasks(max_threads);
      context.epoch_metrics->RecordPipelineWorkers(max_threads);
    }
    FitSinkToScheduledWorkers(*pipeline, sole_sink_producer, worker_limit,
                              max_threads);
    context.scheduler.PrepareExecutors(*pipeline, max_threads);
    auto& executors = context.scheduler.GetExecutors(*pipeline);
    D_ASSERT(executors.size() >= max_threads);

    std::vector<std::shared_ptr<Task>> tasks;
    tasks.reserve(max_threads);
    for (idx_t i = 0; i < max_threads; i++) {
      executors[i]->PrepareForExecution();
      if (context.metrics) {
        tasks.push_back(std::make_shared<RecursiveCTETask<true>>(
          *pipeline, shared_from_this(), *executors[i], context, metric_type));
      } else {
        tasks.push_back(std::make_shared<RecursiveCTETask<false>>(
          *pipeline, shared_from_this(), *executors[i], context, metric_type));
      }
    }
    SetTasks(std::move(tasks));
  }

 private:
  RecursiveSchedulingContext context;
  idx_t worker_limit;
  RecursiveCTEPipelineMetricType metric_type;
  bool sole_sink_producer;
};

class RecursiveCTEInlineFinishEvent : public BasePipelineEvent {
 public:
  explicit RecursiveCTEInlineFinishEvent(Pipeline& pipeline_p)
    : BasePipelineEvent(pipeline_p) {
    total_tasks = 1;
  }

  void Schedule() override {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("RecursiveCTEInlineFinishEvent cannot be scheduled"));
  }
};

static bool IsDirectRecursiveKeyProbe(const PhysicalOperator& op,
                                      TableIndex cte_index) {
  if (op.type != PhysicalOperatorType::RECURSIVE_KEY_JOIN) {
    return false;
  }
  auto& key_join = downCast<PhysicalRecursiveCTEKeyJoin>(op);
  return key_join.StateScan().cte_index == cte_index;
}

static std::vector<bool> FindLaterStages(
  const RecursiveCTEPipelineSchedulePlan& plan, idx_t stage_idx) {
  std::vector<bool> later(plan.stages.size(), false);
  auto pending = plan.stages[stage_idx].dependents;
  while (!pending.empty()) {
    const auto current = pending.back();
    pending.pop_back();
    if (!later[current]) {
      later[current] = true;
      auto& dependents = plan.stages[current].dependents;
      pending.insert(pending.end(), dependents.begin(), dependents.end());
    }
  }
  return later;
}

static void CollectSinks(RecursiveCTEPipelineSchedulePlan& plan,
                         const PhysicalOperator& recursive_sink) {
  reference_map_t<const PhysicalOperator, idx_t> sink_indices;
  for (idx_t stage_idx = 0; stage_idx < plan.stages.size(); stage_idx++) {
    auto& stage = plan.stages[stage_idx];
    if (stage.type != PipelineScheduleStageType::EXECUTE) {
      continue;
    }
    auto sink = stage.pipeline.get().GetSink();
    if (!sink || sink.get() == &recursive_sink) {
      continue;
    }
    const auto [entry, is_new] = sink_indices.emplace(*sink, plan.sinks.size());
    if (is_new) {
      plan.sinks.emplace_back(stage.pipeline.get());
    }
    plan.sinks[entry->second].execute_stages.push_back(stage_idx);
  }
  for (auto& sink : plan.sinks) {
    const auto producers = sink.execute_stages.size();
    if (producers == 1) {
      plan.stages[sink.execute_stages[0]].sole_sink_producer = true;
      sink.concurrent_stages.emplace_back();
      continue;
    }
    std::vector<std::vector<bool>> later_stages;
    later_stages.reserve(producers);
    for (auto stage_idx : sink.execute_stages) {
      later_stages.push_back(FindLaterStages(plan, stage_idx));
    }
    for (idx_t producer = 0; producer < producers; producer++) {
      auto& concurrent = sink.concurrent_stages.emplace_back();
      for (idx_t other = 0; other < producers; other++) {
        if (other != producer &&
            !later_stages[producer][sink.execute_stages[other]] &&
            !later_stages[other][sink.execute_stages[producer]]) {
          concurrent.push_back(sink.execute_stages[other]);
        }
      }
    }
  }
}

std::unique_ptr<RecursiveCTEPipelineSchedulePlan>
BuildRecursivePipelineSchedulePlan(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines,
  const PhysicalOperator& recursive_sink) {
  // The generic schedule is the single source of truth for pipeline lifecycle
  // and dependencies. Recursive execution projects out initialize/complete
  // stages because it resets operator state before each epoch and does not
  // participate in the outer executor's query-completion accounting.
  // Dependencies through those stages are folded onto their nearest retained
  // predecessors. The resulting topology is cached in two forms:
  // 1. a scheduler-free stage plan for the single-thread inline fast path
  // 2. a per-iteration Event graph for the multi-threaded path
  auto plan = std::make_unique<RecursiveCTEPipelineSchedulePlan>();
  reference_map_t<const Pipeline, RecursiveCTEPipelineMetricType>
    pipeline_metric_types;
  reference_set_t<const Pipeline> invariant_build_pipelines;
  for (auto& meta_pipeline : meta_pipelines) {
    auto metric_type = RecursiveCTEPipelineMetricType::RECURSIVE;
    bool is_invariant_build = false;
    if (invariant_meta_pipelines.contains(*meta_pipeline)) {
      auto sink = meta_pipeline->GetSink();
      is_invariant_build = !sink || sink->type != PhysicalOperatorType::CTE;
      metric_type =
        sink && sink->type == PhysicalOperatorType::CTE
          ? RecursiveCTEPipelineMetricType::INVARIANT_CTE_MATERIALIZATION
          : RecursiveCTEPipelineMetricType::INVARIANT_BUILD;
    }
    std::vector<std::shared_ptr<Pipeline>> pipelines;
    meta_pipeline->GetPipelines(pipelines, false);
    for (auto& pipeline : pipelines) {
      if (pipeline_metric_types.emplace(*pipeline, metric_type).second) {
        plan->pipelines.emplace_back(*pipeline);
      }
      if (is_invariant_build) {
        invariant_build_pipelines.insert(*pipeline);
      }
    }
  }
  // Retained invariant meta-pipelines are absent after the first epoch, so
  // build the induced schedule for the active subset and ignore dependencies
  // whose other endpoint is already materialized.
  auto schedule =
    BuildPipelineSchedule(meta_pipelines, PipelineScheduleMode::ACTIVE_SUBSET);
  plan->stages.reserve(schedule->stages.size());
  reference_set_t<PhysicalOperator> invalidate_dedup;
  std::vector<idx_t> recursive_stage_indices(schedule->stages.size(),
                                             DConstants::INVALID_INDEX);
  for (idx_t stage_idx = 0; stage_idx < schedule->stages.size(); stage_idx++) {
    auto& stage = schedule->stages[stage_idx];
    if (stage.type == PipelineScheduleStageType::INITIALIZE ||
        stage.type == PipelineScheduleStageType::COMPLETE) {
      continue;
    }
    auto& pipeline = *stage.pipeline;
    bool has_source_tasks = false;
    auto has_independent_work = invariant_build_pipelines.contains(pipeline);
    if (stage.type == PipelineScheduleStageType::EXECUTE) {
      plan->execute_pipeline_count++;
      auto source = pipeline.GetSource();
      if (source && source->type == PhysicalOperatorType::CTE_SCAN) {
        plan->cte_scan_pipeline_count++;
      }
      has_source_tasks = source && source->HasSourceTasks();
      has_independent_work |=
        source && source->type == PhysicalOperatorType::TABLE_SCAN &&
        pipeline.GetSink().get() != &recursive_sink;
      if (has_source_tasks) {
        plan->has_source_tasks = true;
        plan->source_tasks_write_recursive_output =
          plan->source_tasks_write_recursive_output ||
          pipeline.GetSink().get() == &recursive_sink;
      }
      for (auto& op_ref : pipeline.GetIntermediateOperators()) {
        if (invalidate_dedup.insert(op_ref.get()).second) {
          plan->invalidate_operators.push_back(op_ref);
        }
      }
    }
    recursive_stage_indices[stage_idx] = plan->stages.size();
    auto metric_type = pipeline_metric_types.find(pipeline);
    D_ASSERT(metric_type != pipeline_metric_types.end());
    plan->stages.emplace_back(stage.type, pipeline, has_source_tasks,
                              metric_type->second, has_independent_work);
  }
  for (idx_t stage_idx = 0; stage_idx < schedule->stages.size(); stage_idx++) {
    const auto recursive_stage_idx = recursive_stage_indices[stage_idx];
    if (recursive_stage_idx == DConstants::INVALID_INDEX) {
      continue;
    }
    irs::containers::FlatHashSet<idx_t> visited_dependencies;
    irs::containers::FlatHashSet<idx_t> resolved_dependencies;
    std::vector<idx_t> pending_dependencies =
      schedule->stages[stage_idx].dependencies;
    while (!pending_dependencies.empty()) {
      const auto dependency = pending_dependencies.back();
      pending_dependencies.pop_back();
      if (!visited_dependencies.insert(dependency).second) {
        continue;
      }
      const auto recursive_dependency = recursive_stage_indices[dependency];
      if (recursive_dependency != DConstants::INVALID_INDEX) {
        resolved_dependencies.insert(recursive_dependency);
        continue;
      }
      for (auto transitive_dependency :
           schedule->stages[dependency].dependencies) {
        pending_dependencies.push_back(transitive_dependency);
      }
    }
    for (auto recursive_dependency : resolved_dependencies) {
      plan->stages[recursive_stage_idx].dependency_count++;
      plan->stages[recursive_dependency].dependents.push_back(
        recursive_stage_idx);
    }
  }
  for (auto& pipeline : schedule->initialize_on_schedule_pipelines) {
    plan->initialize_on_schedule_pipelines.push_back(pipeline);
  }
  CollectSinks(*plan, recursive_sink);
  return plan;
}

static bool ContainsVisibleRecursiveScanInternal(
  const PhysicalOperator& op, TableIndex cte_index,
  reference_set_t<const PhysicalOperator>& visited) {
  if (!visited.insert(op).second) {
    return false;
  }
  if (op.type == PhysicalOperatorType::RECURSIVE_CTE_SCAN ||
      op.type == PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN) {
    auto& scan = downCast<PhysicalColumnDataScan>(op);
    if (scan.cte_index == cte_index) {
      return true;
    }
  }
  for (auto& child : op.GetChildren()) {
    if (ContainsVisibleRecursiveScanInternal(child.get(), cte_index, visited)) {
      return true;
    }
  }
  return false;
}

static bool ContainsVisibleRecursiveScan(const PhysicalOperator& op,
                                         TableIndex cte_index) {
  reference_set_t<const PhysicalOperator> visited;
  return ContainsVisibleRecursiveScanInternal(op, cte_index, visited);
}

void CountDirectRecursiveReferences(const PhysicalOperator& op,
                                    TableIndex cte_index,
                                    RecursiveCTEReferenceInfo& references) {
  if (IsDirectRecursiveKeyProbe(op, cte_index)) {
    auto& key_join = downCast<PhysicalRecursiveCTEKeyJoin>(op);
    if (key_join.Layout().IsPartial()) {
      references.partial_key_probes++;
    } else {
      references.exact_key_probes++;
    }
    auto& probe = key_join.children[0].get();
    if (!ContainsVisibleRecursiveScan(probe, cte_index)) {
      const auto probe_work_units =
        probe.estimated_cardinality / STANDARD_VECTOR_SIZE +
        (probe.estimated_cardinality % STANDARD_VECTOR_SIZE != 0);
      references.direct_probe_work_units =
        std::max(references.direct_probe_work_units, probe_work_units);
    }
    return;
  }
  if (op.type != PhysicalOperatorType::RECURSIVE_CTE_SCAN &&
      op.type != PhysicalOperatorType::RECURSIVE_RECURRING_CTE_SCAN) {
    return;
  }
  auto& scan = downCast<PhysicalColumnDataScan>(op);
  if (scan.cte_index != cte_index) {
    return;
  }
  if (op.type == PhysicalOperatorType::RECURSIVE_CTE_SCAN) {
    references.frontier_scans++;
  } else {
    references.recurring_scans++;
  }
}

static bool OperatorDirectlyDependsOnRecursiveInput(const PhysicalOperator& op,
                                                    TableIndex cte_index) {
  RecursiveCTEReferenceInfo references;
  CountDirectRecursiveReferences(op, cte_index, references);
  return references.HasReferences();
}

static bool PipelineDirectlyDependsOnRecursiveInput(Pipeline& pipeline,
                                                    TableIndex cte_index) {
  auto source = pipeline.GetSource();
  if (source && OperatorDirectlyDependsOnRecursiveInput(*source, cte_index)) {
    return true;
  }
  for (auto& op : pipeline.GetIntermediateOperators()) {
    if (OperatorDirectlyDependsOnRecursiveInput(op.get(), cte_index)) {
      return true;
    }
  }
  return false;
}

static bool PipelineIsRepeatable(
  Pipeline& pipeline,
  const reference_set_t<const PhysicalOperator>& non_repeatable_operators) {
  auto source = pipeline.GetSource();
  if (source && non_repeatable_operators.find(*source) !=
                  non_repeatable_operators.end()) {
    return false;
  }
  for (auto& op : pipeline.GetIntermediateOperators()) {
    if (non_repeatable_operators.find(op) != non_repeatable_operators.end()) {
      return false;
    }
  }
  auto sink = pipeline.GetSink();
  return !sink ||
         non_repeatable_operators.find(*sink) == non_repeatable_operators.end();
}

reference_set_t<const MetaPipeline> FindInvariantRecursiveMetaPipelines(
  std::span<const std::shared_ptr<MetaPipeline>> meta_pipelines,
  TableIndex cte_index,
  const reference_set_t<const PhysicalOperator>& non_repeatable_operators) {
  // By default the recursive executor reruns every meta-pipeline in the
  // recursive member each iteration because the generic scheduling
  // infrastructure does not know which build-side subplans are independent of
  // the current recursive frontier. For small recursive workloads that repeats
  // expensive setup for static subplans. Classify only JOIN_BUILD
  // meta-pipelines that are transitively independent from the recursive input
  // and whose build side does not propagate rows back into the recursive
  // result, so their materialized state can safely survive later iterations.
  reference_map_t<const Pipeline, std::reference_wrapper<const MetaPipeline>>
    pipeline_to_meta_pipeline;
  reference_set_t<const MetaPipeline> variant_meta_pipelines;

  for (auto& meta_pipeline : meta_pipelines) {
    std::vector<std::shared_ptr<Pipeline>> pipelines;
    meta_pipeline->GetPipelines(pipelines, false);
    for (auto& pipeline : pipelines) {
      pipeline_to_meta_pipeline.emplace(*pipeline, *meta_pipeline);
      if (PipelineDirectlyDependsOnRecursiveInput(*pipeline, cte_index) ||
          !PipelineIsRepeatable(*pipeline, non_repeatable_operators)) {
        variant_meta_pipelines.insert(*meta_pipeline);
      }
    }
  }

  bool changed = true;
  while (changed) {
    changed = false;
    for (auto& meta_pipeline : meta_pipelines) {
      if (variant_meta_pipelines.find(*meta_pipeline) !=
          variant_meta_pipelines.end()) {
        continue;
      }

      bool depends_on_variant = false;
      std::vector<std::shared_ptr<Pipeline>> pipelines;
      meta_pipeline->GetPipelines(pipelines, false);
      for (auto& pipeline : pipelines) {
        for (auto& dependency : pipeline->GetAllDependencies()) {
          auto dep_entry = pipeline_to_meta_pipeline.find(*dependency);
          if (dep_entry == pipeline_to_meta_pipeline.end()) {
            continue;
          }
          if (variant_meta_pipelines.find(dep_entry->second) !=
              variant_meta_pipelines.end()) {
            depends_on_variant = true;
            break;
          }
        }
        if (depends_on_variant) {
          break;
        }
      }
      if (depends_on_variant) {
        variant_meta_pipelines.insert(*meta_pipeline);
        changed = true;
      }
    }
  }

  reference_set_t<const MetaPipeline> result;
  for (auto& meta_pipeline : meta_pipelines) {
    auto sink = meta_pipeline->GetSink();
    if (!sink) {
      continue;
    }

    bool can_cache_build = false;
    switch (sink->type) {
      case PhysicalOperatorType::CTE: {
        auto& cte = downCast<PhysicalCTE>(*sink);
        can_cache_build =
          meta_pipeline->Type() == MetaPipelineType::REGULAR &&
          !cte.cte_body_has_side_effects &&
          cte.GetExecutionMode() == CTEExecutionMode::MATERIALIZED;
        break;
      }
      case PhysicalOperatorType::HASH_JOIN: {
        if (meta_pipeline->Type() != MetaPipelineType::JOIN_BUILD) {
          break;
        }
        auto& hash_join = downCast<PhysicalHashJoin>(*sink);
        can_cache_build = !PropagatesBuildSide(hash_join.join_type);
        break;
      }
      case PhysicalOperatorType::NESTED_LOOP_JOIN: {
        if (meta_pipeline->Type() != MetaPipelineType::JOIN_BUILD) {
          break;
        }
        auto& nested_loop_join = downCast<PhysicalNestedLoopJoin>(*sink);
        can_cache_build = !PropagatesBuildSide(nested_loop_join.join_type);
        break;
      }
      case PhysicalOperatorType::BLOCKWISE_NL_JOIN: {
        if (meta_pipeline->Type() != MetaPipelineType::JOIN_BUILD) {
          break;
        }
        auto& blockwise_nl_join = downCast<PhysicalBlockwiseNLJoin>(*sink);
        can_cache_build = !PropagatesBuildSide(blockwise_nl_join.join_type);
        break;
      }
      case PhysicalOperatorType::CROSS_PRODUCT:
        can_cache_build = meta_pipeline->Type() == MetaPipelineType::JOIN_BUILD;
        break;
      default:
        break;
    }
    if (!can_cache_build) {
      continue;
    }
    if (variant_meta_pipelines.find(*meta_pipeline) ==
        variant_meta_pipelines.end()) {
      result.insert(*meta_pipeline);
    }
  }
  return result;
}

void ConfigureInvariantRecursiveBuildReuse(
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines,
  bool preserve_build) {
  for (auto& meta_pipeline_ref : invariant_meta_pipelines) {
    auto sink = meta_pipeline_ref.get().GetSink();
    if (!sink || sink->type != PhysicalOperatorType::HASH_JOIN) {
      continue;
    }
    downCast<PhysicalHashJoin>(*sink).SetPreserveBuildForRecursiveReuse(
      preserve_build);
  }
}

bool InvariantRecursiveBuildsRemainReusable(
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines) {
  // Recursive invariant caching may omit these meta-pipelines entirely after
  // the first materialization. That is only safe if every invariant HASH_JOIN
  // actually kept a reusable in-memory build side. External/spilled hash joins
  // run through mutable partition/probe-spill rounds and must therefore stay in
  // the active recursive schedule instead of being treated as "materialized
  // once".
  for (auto& meta_pipeline_ref : invariant_meta_pipelines) {
    auto sink = meta_pipeline_ref.get().GetSink();
    if (!sink || sink->type != PhysicalOperatorType::HASH_JOIN) {
      continue;
    }
    if (!downCast<PhysicalHashJoin>(*sink)
           .CanPreserveBuildForRecursiveReuse()) {
      return false;
    }
  }
  return true;
}

void RecordInvariantRetentionTransition(
  RecursiveCTEMetrics& metrics,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines) {
  for (auto& meta_pipeline : invariant_meta_pipelines) {
    auto sink = meta_pipeline.get().GetSink();
    if (sink && sink->type == PhysicalOperatorType::CTE) {
      metrics.RecordRetainedCTEMaterialization();
    } else {
      metrics.RecordRetainedBuild();
    }
  }
}

void RecordInvariantRetentionReuse(
  RecursiveCTEMetrics& metrics,
  const reference_set_t<const MetaPipeline>& invariant_meta_pipelines) {
  for (auto& meta_pipeline : invariant_meta_pipelines) {
    auto sink = meta_pipeline.get().GetSink();
    if (sink && sink->type == PhysicalOperatorType::CTE) {
      metrics.RecordRetainedCTEReuse();
    }
  }
}

void ScheduleRecursivePlan(const RecursiveCTEPipelineSchedulePlan& plan,
                           const RecursiveSchedulingContext& context,
                           RecursiveCTEEpochProgress& progress,
                           const RecursiveCTEParallelism& parallelism) {
  for (auto& pipeline : plan.initialize_on_schedule_pipelines) {
    pipeline.get().ResetSource(true);
  }

  auto& events = progress.events;
  events.reserve(plan.stages.size());
  for (auto& stage : plan.stages) {
    auto pipeline = stage.pipeline.get().shared_from_this();
    switch (stage.type) {
      case PipelineScheduleStageType::EXECUTE:
        events.push_back(std::make_shared<RecursiveCTEPipelineEvent>(
          std::move(pipeline), context,
          GetRecursiveStageWorkerLimit(stage, parallelism,
                                       progress.configured_threads),
          stage));
        break;
      case PipelineScheduleStageType::PREPARE_FINISH:
        events.push_back(
          std::make_shared<PipelinePrepareFinishEvent>(std::move(pipeline)));
        break;
      case PipelineScheduleStageType::FINISH:
        events.push_back(
          std::make_shared<PipelineFinishEvent>(std::move(pipeline)));
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported recursive schedule stage"));
    }
  }

  for (idx_t stage_idx = 0; stage_idx < plan.stages.size(); stage_idx++) {
    for (auto dependent_stage : plan.stages[stage_idx].dependents) {
      events[dependent_stage]->AddDependency(*events[stage_idx]);
    }
  }
  for (auto& event : events) {
    progress.wake_event->AddDependency(*event);
  }

  for (auto& event : events) {
    if (event->HasDependencies()) {
      continue;
    }
    event->Schedule();
    if (!event->HasTasks() && !event->IsFinished() &&
        event->AutoFinishWithoutTasks()) {
      event->Finish();
    }
  }
}

template<bool COLLECT_METRICS>
static bool RunInlinePipeline(const RecursiveSchedulingContext& context,
                              PipelineExecutor& pipeline_executor,
                              RecursiveCTEPipelineMetricType metric_type,
                              const InterruptState& interrupt_state) {
  const auto execute_start = COLLECT_METRICS ? TimePoint::Tick() : TimePoint();
  const auto result =
    pipeline_executor.Execute(TaskExecutionMode::PROCESS_PARTIAL);
  if constexpr (COLLECT_METRICS) {
    context.epoch_metrics->RecordPipelineExecution(
      metric_type, NumericCast<idx_t>(execute_start.ElapsedNanos()));
  }
  if (result == PipelineExecuteResult::NOT_FINISHED) {
    interrupt_state.Callback();
  }
  return result == PipelineExecuteResult::FINISHED;
}

static bool FinalizeInline(Pipeline& pipeline,
                           RecursiveCTEEpochProgress& progress,
                           ClientContext& context,
                           InterruptState interrupt_state) {
  auto& finish_event = *progress.stage_event;
  auto& operators = pipeline.GetIntermediateOperators();
  for (; progress.finish_operator_idx < operators.size();
       progress.finish_operator_idx++) {
    auto& op = operators[progress.finish_operator_idx].get();
    if (!op.RequiresOperatorFinalize()) {
      continue;
    }
    OperatorFinalizeInput input{*op.op_state, interrupt_state};
    if (op.OperatorFinalize(pipeline, finish_event, context, input) ==
        OperatorFinalResultType::BLOCKED) {
      return false;
    }
  }
  auto& sink = *pipeline.GetSink();
  OperatorSinkFinalizeInput input{*sink.sink_state, interrupt_state};
  const auto sink_state = sink.Finalize(pipeline, finish_event, context, input);
  if (sink_state == SinkFinalizeType::BLOCKED) {
    return false;
  }
  sink.sink_state->state = sink_state;
  return true;
}

template<bool COLLECT_METRICS>
static bool DriveRecursiveInlinePlanInternal(
  const RecursiveSchedulingContext& context,
  RecursiveCTEEpochProgress& progress,
  const RecursiveCTEPipelineSchedulePlan& plan,
  const InterruptState& interrupt_state) {
  auto& scheduler = context.scheduler;
  auto& executor = context.executor;

  while (progress.ready_idx < scheduler.ReadyStageCount()) {
    const auto stage_idx = scheduler.ReadyStage(progress.ready_idx);
    auto& stage = plan.stages[stage_idx];
    auto& pipeline = stage.pipeline.get();
    switch (stage.type) {
      case PipelineScheduleStageType::EXECUTE: {
        if (progress.step == RecursiveCTEStageStep::START) {
          pipeline.InitializeOperatorState();
          pipeline.ResetSourceForReschedule();
          const auto worker_limit = GetRecursiveStageWorkerLimit(
            stage, RecursiveCTEParallelism(1), progress.configured_threads);
          const auto max_threads =
            GetRecursivePipelineMaxThreads(pipeline, worker_limit);
          if (max_threads > 1) {
            auto event = std::make_shared<RecursiveCTEPipelineEvent>(
              pipeline.shared_from_this(), context, worker_limit, stage);
            progress.wake_event = std::make_shared<RecursiveCTEWakeEvent>(
              executor, interrupt_state);
            progress.wake_event->AddDependency(*event);
            event->SchedulePrepared(max_threads);
            progress.stage_event = std::move(event);
            progress.step = RecursiveCTEStageStep::EVENT_WAIT;
          } else {
            FitSinkToScheduledWorkers(pipeline, stage.sole_sink_producer,
                                      worker_limit, max_threads);
            scheduler.PrepareExecutors(pipeline, max_threads);
            auto& pipeline_executor = *scheduler.GetExecutors(pipeline)[0];
            pipeline_executor.PrepareForExecution();
            pipeline_executor.SetInterruptState(interrupt_state);
            if constexpr (COLLECT_METRICS) {
              context.metrics->RecordTasks(1);
            }
            progress.step = RecursiveCTEStageStep::PIPELINE_RUNNING;
          }
        }
        if (progress.step == RecursiveCTEStageStep::PIPELINE_RUNNING) {
          if (!RunInlinePipeline<COLLECT_METRICS>(
                context, *scheduler.GetExecutors(pipeline)[0],
                stage.metric_type, interrupt_state)) {
            return false;
          }
        } else if (progress.wake_event->Arm()) {
          return false;
        }
        break;
      }
      case PipelineScheduleStageType::PREPARE_FINISH:
        pipeline.PrepareFinalize();
        break;
      case PipelineScheduleStageType::FINISH: {
        if (progress.step == RecursiveCTEStageStep::START) {
          progress.stage_event =
            std::make_shared<RecursiveCTEInlineFinishEvent>(pipeline);
          progress.finish_operator_idx = 0;
          progress.step = RecursiveCTEStageStep::FINISH_FINALIZE;
        }
        if (progress.step == RecursiveCTEStageStep::FINISH_FINALIZE) {
          if (!FinalizeInline(pipeline, progress, executor.context,
                              interrupt_state)) {
            return false;
          }
          if (auto inserted_event = progress.stage_event->LastInsertedEvent()) {
            progress.wake_event = std::make_shared<RecursiveCTEWakeEvent>(
              executor, interrupt_state);
            progress.wake_event->AddDependency(*inserted_event);
          }
          progress.stage_event->FinishTask();
          progress.step = RecursiveCTEStageStep::FINISH_EVENT_WAIT;
        }
        if (progress.wake_event && progress.wake_event->Arm()) {
          return false;
        }
        break;
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported recursive inline stage"));
    }

    progress.stage_event.reset();
    progress.wake_event.reset();
    progress.step = RecursiveCTEStageStep::START;
    scheduler.CompleteInlineStage(plan, stage_idx);
    progress.ready_idx++;
  }

  if (scheduler.ReadyStageCount() != plan.stages.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Recursive inline plan did not schedule every stage"));
  }
  return true;
}

bool DriveRecursiveInlinePlan(const RecursiveSchedulingContext& context,
                              RecursiveCTEEpochProgress& progress,
                              const RecursiveCTEPipelineSchedulePlan& plan,
                              const InterruptState& interrupt_state) {
  return context.metrics ? DriveRecursiveInlinePlanInternal<true>(
                             context, progress, plan, interrupt_state)
                         : DriveRecursiveInlinePlanInternal<false>(
                             context, progress, plan, interrupt_state);
}

void GatherCTEScans(
  const PhysicalOperator& op,
  std::vector<std::reference_wrapper<const PhysicalOperator>>& cte_scans) {
  if (op.type == PhysicalOperatorType::CTE_SCAN) {
    cte_scans.push_back(op);
  }
  for (auto child : op.GetChildren()) {
    GatherCTEScans(child.get(), cte_scans);
  }
}

static void GatherRecursiveScansInternal(
  PhysicalOperator& op, TableIndex cte_index,
  std::vector<std::reference_wrapper<PhysicalColumnDataScan>>& recursive_scans,
  reference_set_t<const PhysicalOperator>& visited) {
  if (!visited.insert(op).second) {
    return;
  }
  if (op.type == PhysicalOperatorType::RECURSIVE_CTE_SCAN) {
    auto& scan = downCast<PhysicalColumnDataScan>(op);
    if (scan.cte_index == cte_index) {
      recursive_scans.push_back(scan);
    }
  }
  for (auto& child : op.children) {
    GatherRecursiveScansInternal(child.get(), cte_index, recursive_scans,
                                 visited);
  }
}

void GatherRecursiveScans(
  PhysicalOperator& op, TableIndex cte_index,
  std::vector<std::reference_wrapper<PhysicalColumnDataScan>>&
    recursive_scans) {
  reference_set_t<const PhysicalOperator> visited;
  GatherRecursiveScansInternal(op, cte_index, recursive_scans, visited);
}

}  // namespace duckdb
