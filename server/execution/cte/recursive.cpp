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

#include "server/execution/cte/recursive.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <cmath>
#include <span>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/execution/cte/recursive_keyed_state.hpp"
#include "server/execution/cte/recursive_state.hpp"
#include "server/execution/cte/recursive_union_state.hpp"
#include "server/execution/pipeline/pipeline_executor.hpp"

namespace duckdb {

RecursiveCTEPartialKeySpec::RecursiveCTEPartialKeySpec(
  std::vector<idx_t> indices_p, idx_t full_key_count)
  : indices(std::move(indices_p)) {
  if (indices.empty() || indices.size() >= full_key_count ||
      !absl::c_is_sorted(indices) ||
      absl::c_adjacent_find(indices) != indices.end() ||
      indices.back() >= full_key_count) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Invalid USING KEY partial-key index specification"));
  }
}

PhysicalRecursiveCTE::PhysicalRecursiveCTE(
  PhysicalPlan& physical_plan, Identifier ctename, TableIndex table_index,
  std::vector<LogicalType> types, RecursiveCTEMode mode, PhysicalOperator& top,
  PhysicalOperator& bottom, idx_t estimated_cardinality)
  : PhysicalOperator(physical_plan, PhysicalOperatorType::RECURSIVE_CTE,
                     std::move(types), estimated_cardinality),
    ctename(std::move(ctename)),
    table_index(table_index),
    mode(mode),
    shared_executor_pool(std::make_shared<RecursiveExecutorPool>()) {
  children.push_back(top);
  children.push_back(bottom);
}

PhysicalRecursiveCTE::~PhysicalRecursiveCTE() = default;

idx_t PhysicalRecursiveCTE::NextMetricsInvocation() const {
  return metrics_invocations.fetch_add(1) + 1;
}

//===--------------------------------------------------------------------===//
// Sink State
//===--------------------------------------------------------------------===//
RecursiveCTEState::RecursiveCTEState(ClientContext& context,
                                     const PhysicalRecursiveCTE& op)
  : op(op),
    context(context),
    allow_executor_reuse(!SDB_FAILURE_ARMED("disable_caching_operators")),
    metrics(context, op),
    scheduler(op.shared_executor_pool, allow_executor_reuse) {
  if (metrics.Enabled()) {
    epoch_metrics = std::make_unique<RecursiveCTEEpochMetrics>();
  }
}

RecursiveCTEState::~RecursiveCTEState() {}

void RecursiveCTEState::LogMetrics(
  std::span<const std::unique_ptr<RecursiveCTEPartialKeyIndex>>
    partial_key_indexes) {
  metrics.Log(partial_key_indexes);
  if (epoch_metrics) {
    metrics.LogEpochSummary(*epoch_metrics);
  }
}

void RecursiveCTEState::RecordSinkMetrics(idx_t wait_ns, idx_t work_ns,
                                          idx_t rows) {
  metrics.RecordSink(wait_ns, work_ns, rows);
}

std::unique_ptr<GlobalSinkState> PhysicalRecursiveCTE::GetGlobalSinkState(
  ClientContext& context) const {
  if (UsingKey()) {
    return std::make_unique<RecursiveCTEKeyedState>(context, *this);
  }
  return std::make_unique<RecursiveCTEUnionState>(context, *this);
}

std::unique_ptr<LocalSinkState> PhysicalRecursiveCTE::GetLocalSinkState(
  ExecutionContext& context) const {
  return downCast<RecursiveCTEState>(*sink_state).GetLocalSinkState(context);
}

SinkResultType PhysicalRecursiveCTE::Sink(ExecutionContext& context,
                                          DataChunk& chunk,
                                          OperatorSinkInput& input) const {
  return downCast<RecursiveCTEState>(input.global_state)
    .Sink(context, chunk, input);
}

void PhysicalRecursiveCTE::PrepareFinalize(ClientContext& context,
                                           GlobalSinkState& sink_state) const {
  if (UsingKey()) {
    downCast<RecursiveCTEKeyedState>(sink_state).CommitUsingKeyUpdates();
  }
}

SinkCombineResultType PhysicalRecursiveCTE::Combine(
  ExecutionContext& context, OperatorSinkCombineInput& input) const {
  return downCast<RecursiveCTEState>(input.global_state)
    .Combine(context, input);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
SourceResultType PhysicalRecursiveCTE::GetDataInternal(
  ExecutionContext& context, DataChunk& chunk,
  OperatorSourceInput& input) const {
  return downCast<RecursiveCTEState>(*sink_state)
    .GetData(context, chunk, input);
}

std::unique_ptr<GlobalSourceState> PhysicalRecursiveCTE::GetGlobalSourceState(
  ClientContext& context) const {
  if (UsingKey()) {
    return std::make_unique<RecursiveCTEGlobalSourceState>();
  }
  return std::make_unique<RecursiveCTEUnionGlobalSourceState>(
    TaskScheduler::QueryThreads(context));
}

std::unique_ptr<LocalSourceState> PhysicalRecursiveCTE::GetLocalSourceState(
  ExecutionContext& context, GlobalSourceState& gstate) const {
  if (UsingKey()) {
    return std::make_unique<LocalSourceState>();
  }
  return std::make_unique<RecursiveCTEUnionLocalSourceState>();
}

void RecursiveCTEGlobalSourceState::StartIteration(idx_t row_count) {
  absl::MutexLock guard(iteration_lock);
  if (iterations == 0) {
    anchor_rows = row_count;
  }
  iterations++;
  iteration_start_rows = emitted_rows.load(std::memory_order_relaxed);
  previous_iteration_rows = iteration_rows;
  iteration_rows = row_count;
}

void RecursiveCTEGlobalSourceState::StartFinalDrain(idx_t row_count) {
  absl::MutexLock guard(iteration_lock);
  draining = true;
  iteration_start_rows = emitted_rows.load(std::memory_order_relaxed);
  iteration_rows = row_count;
}

ProgressData RecursiveCTEGlobalSourceState::GetProgress() {
  if (finished.load(std::memory_order_relaxed)) {
    return ProgressData{1.0, 1.0, false};
  }
  auto emitted =
    static_cast<double>(emitted_rows.load(std::memory_order_relaxed));
  double fraction;
  {
    absl::MutexLock guard(iteration_lock);
    if (draining) {
      // the final state of a USING KEY recursion is emitted in one go - its
      // size is known
      auto total = static_cast<double>(iteration_start_rows + iteration_rows);
      fraction = total == 0 ? 1.0 : emitted / total;
    } else {
      // the total number of rows is unknown - converge towards 100% as rows are
      // emitted, logarithmically in the number of rows relative to the first
      // iteration (50% after one anchor's worth of rows, 67% after 3, 91% after
      // ~1000)
      auto anchor = static_cast<double>(std::max<idx_t>(anchor_rows, 1));
      fraction = 1 - 1 / (1 + std::log2(1 + emitted / anchor));
      // if the iterations are shrinking, extrapolate the remaining rows as a
      // geometric series
      if (iteration_rows < previous_iteration_rows) {
        auto current = static_cast<double>(iteration_rows);
        auto ratio = current / static_cast<double>(previous_iteration_rows);
        auto total = static_cast<double>(iteration_start_rows) + current +
                     current * ratio / (1 - ratio);
        if (total > 0) {
          fraction = std::max<double>(fraction, emitted / total);
        }
      }
      // we are not done until the recursion finishes
      fraction = std::min<double>(fraction, 0.999);
    }
  }
  // the estimate can drop when an iteration is larger than expected
  return progress.Update(
    ProgressData{std::min<double>(fraction, 1.0), 1.0, false});
}

ProgressData PhysicalRecursiveCTE::GetProgress(
  ClientContext& context, GlobalSourceState& gstate) const {
  return downCast<RecursiveCTEGlobalSourceState>(gstate).GetProgress();
}

std::vector<std::reference_wrapper<const PhysicalOperator>>
PhysicalRecursiveCTE::GetSources() const {
  return {*this};
}

InsertionOrderPreservingMap<std::string> PhysicalRecursiveCTE::ParamsToString()
  const {
  InsertionOrderPreservingMap<std::string> result;
  result["CTE Name"] = ctename.GetIdentifierName();
  result["Table Index"] = absl::StrCat(table_index.index);
  if (UsingKey()) {
    result["Keys"] = absl::StrJoin(
      distinct_idx, "\n",
      [](std::string* out, idx_t index) { absl::StrAppend(out, "#", index); });
    result["Aggregates"] =
      absl::StrJoin(std::span(payload_aggregates.data(), payload_idx.size()),
                    "\n", AggregateNameFormatter());
  }
  SetEstimatedCardinality(result, estimated_cardinality);
  return result;
}

}  // namespace duckdb
