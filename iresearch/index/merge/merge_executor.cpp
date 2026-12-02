////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/index/merge/merge_executor.hpp"

#include <absl/base/thread_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <cstdint>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/execution/physical_operator.hpp>
#include <duckdb/execution/physical_operator_states.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/parallel/task_executor.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <optional>
#include <utility>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/merge_work.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

bool Shuffled() {
  SDB_IF_FAILURE("irs::ExecuteMerge::Shuffle") { return true; }
  return false;
}

class MergeRun {
 public:
  MergeRun(MergePlan& plan, size_t threads)
    : _plan{plan}, _work{plan.Units(), plan.Ivf(), threads, Shuffled()} {}

  MergeRun(const MergeRun&) = delete;
  MergeRun& operator=(const MergeRun&) = delete;

  void Work();

  bool Failed() const {
    absl::MutexLock lock{&_mutex};
    return _failed;
  }

 private:
  bool Ready() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex) {
    return _failed || _work.Done() || _work.Pick() || !_work.Running();
  }

  std::optional<size_t> Take();
  void Finish(size_t unit, bool ok);

  MergePlan& _plan;
  mutable absl::Mutex _mutex;
  MergeWork _work ABSL_GUARDED_BY(_mutex);
  bool _failed ABSL_GUARDED_BY(_mutex) = false;
};

std::optional<size_t> MergeRun::Take() {
  absl::MutexLock lock{&_mutex};
  _mutex.Await(absl::Condition{this, &MergeRun::Ready});
  if (_failed || _work.Done()) {
    return std::nullopt;
  }
  const auto unit = _work.Pick();
  SDB_ASSERT(unit);
  if (!unit) [[unlikely]] {
    _failed = true;
    return std::nullopt;
  }
  _work.Start(*unit);
  return unit;
}

void MergeRun::Finish(size_t unit, bool ok) {
  absl::MutexLock lock{&_mutex};
  _work.Finish(unit);
  if (!ok) {
    _failed = true;
    _plan.Abort();
  }
}

void MergeRun::Work() {
  while (const auto unit = Take()) {
    absl::Cleanup failed = [&]() noexcept { Finish(*unit, false); };
    const bool ok = _plan.RunUnit(*unit);
    std::move(failed).Cancel();
    Finish(*unit, ok);
  }
}

class UnitTask final : public duckdb::BaseExecutorTask {
 public:
  UnitTask(duckdb::TaskExecutor& executor, MergeRun& run) noexcept
    : BaseExecutorTask{executor}, _run{run} {}

  void ExecuteTask() final { _run.Work(); }

 private:
  MergeRun& _run;
};

struct StatementRun {
  StatementRun(MergePlan& plan, size_t threads)
    : plan{plan}, work{plan.Units(), plan.Ivf(), threads, Shuffled()} {}

  MergePlan& plan;
  MergeWork work;
  bool failed = false;
};

struct MergeWorkGlobalState final : duckdb::GlobalSourceState {
  MergeWorkGlobalState(StatementRun& run, duckdb::idx_t threads) noexcept
    : run{run}, threads{threads} {}

  duckdb::idx_t MaxThreads() final { return threads; }

  StatementRun& run;
  duckdb::idx_t threads;
};

struct MergeWorkLocalState final : duckdb::LocalSourceState {
  std::unique_ptr<MergeUnitItem> item;
  size_t unit = 0;
};

using Guard = duckdb::annotated_lock_guard<duckdb::annotated_mutex>;

class PhysicalMergeWork final : public duckdb::PhysicalOperator {
 public:
  PhysicalMergeWork(duckdb::PhysicalPlan& physical_plan, StatementRun& run,
                    duckdb::idx_t threads)
    : duckdb::PhysicalOperator{physical_plan,
                               duckdb::PhysicalOperatorType::EXTENSION,
                               {duckdb::LogicalType::BIGINT},
                               0},
      _run{run},
      _threads{threads} {}

  bool IsSource() const final { return true; }
  bool ParallelSource() const final { return true; }
  duckdb::OrderPreservationType SourceOrder() const final {
    return duckdb::OrderPreservationType::NO_ORDER;
  }

  duckdb::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext&) const final {
    return duckdb::make_uniq<MergeWorkGlobalState>(_run, _threads);
  }

  duckdb::unique_ptr<duckdb::LocalSourceState> GetLocalSourceState(
    duckdb::ExecutionContext&, duckdb::GlobalSourceState&) const final {
    return duckdb::make_uniq<MergeWorkLocalState>();
  }

  duckdb::string GetName() const final { return "MERGE_WORK"; }

 protected:
  duckdb::SourceResultType GetDataInternal(
    duckdb::ExecutionContext&, duckdb::DataChunk&,
    duckdb::OperatorSourceInput& input) const final;

 private:
  StatementRun& _run;
  duckdb::idx_t _threads;
};

duckdb::SourceResultType PhysicalMergeWork::GetDataInternal(
  duckdb::ExecutionContext&, duckdb::DataChunk&,
  duckdb::OperatorSourceInput& input) const {
  auto& global = input.global_state.Cast<MergeWorkGlobalState>();
  auto& local = input.local_state.Cast<MergeWorkLocalState>();
  if (!local.item) {
    {
      Guard guard{global.lock};
      if (_run.failed || _run.work.Done()) {
        return duckdb::SourceResultType::FINISHED;
      }
      const auto unit = _run.work.Pick();
      if (!unit) {
        SDB_ASSERT(_run.work.Running());
        if (!_run.work.Running()) [[unlikely]] {
          _run.failed = true;
          return duckdb::SourceResultType::FINISHED;
        }
        return global.BlockSource(input.interrupt_state);
      }
      _run.work.Start(*unit);
      local.unit = *unit;
    }
    local.item = _run.plan.StartUnit(local.unit);
  }
  if (local.item->Step()) {
    return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }
  const bool ok = !local.item->Failed();
  local.item.reset();
  Guard guard{global.lock};
  _run.work.Finish(local.unit);
  if (!ok) {
    _run.failed = true;
    _run.plan.Abort();
  }
  global.UnblockTasks();
  return ok ? duckdb::SourceResultType::HAVE_MORE_OUTPUT
            : duckdb::SourceResultType::FINISHED;
}

class LogicalMergeWork final : public duckdb::LogicalExtensionOperator {
 public:
  LogicalMergeWork(StatementRun& run, duckdb::idx_t threads) noexcept
    : _run{run}, _threads{threads} {}

  void ResolveTypes() final { types = {duckdb::LogicalType::BIGINT}; }

  duckdb::vector<duckdb::ColumnBinding> GetColumnBindings() final {
    return GenerateColumnBindings(duckdb::TableIndex{0}, 1);
  }

  duckdb::vector<duckdb::TableIndex> GetTableIndex() const final {
    return {duckdb::TableIndex{0}};
  }

  duckdb::string GetName() const final { return "MERGE_WORK"; }

  bool RequireOptimizer() const final { return false; }

  bool SupportSerialization() const final { return false; }

  duckdb::PhysicalOperator& CreatePlan(
    duckdb::ClientContext&, duckdb::PhysicalPlanGenerator& planner) final {
    return planner.Make<PhysicalMergeWork>(_run, _threads);
  }

 private:
  StatementRun& _run;
  duckdb::idx_t _threads;
};

template<typename Run>
WrittenSegment Merge(std::shared_ptr<const SegmentDirectory> directory,
                     uint64_t id, MergeDocMap& doc_map,
                     const SegmentWriterOptions& options,
                     const MergeProgress& progress, MergeProfile* profile,
                     bool presorted, Run&& run) {
  FileTracker tracker{directory->Fs(), directory->Root(), FileName(id), 0,
                      directory->Released()};
  bool merged = false;
  absl::Cleanup remove = [&]() noexcept {
    if (!merged) [[unlikely]] {
      tracker.Remove();
    }
  };
  MergePlan plan{directory, tracker, doc_map, options, progress, presorted};
  absl::Cleanup report = [&plan, profile]() noexcept {
    if (profile) {
      *profile = plan.Profile();
    }
  };
  if (!run(plan)) {
    return {};
  }
  WrittenSegment written{
    .segment = OpenWritten(directory, tracker, id, plan.Docs(),
                           plan.TakeColumns(), plan.TakeInputs(), {}),
  };
  merged = true;
  return written;
}

}  // namespace

MergeWorkers MergeWorkersOf(duckdb::ClientContext& context) {
  return {
    .scheduler = duckdb::TaskScheduler::GetScheduler(context),
    .account = context.GetSchedulerAccount(),
    .threads = duckdb::TaskScheduler::QueryThreads(context),
  };
}

bool ExecuteMerge(MergePlan& plan) {
  SDB_IF_FAILURE("irs::ExecuteMerge") { return false; }
  const auto& workers = plan.Workers();
  MergeRun run{plan, workers.threads};
  duckdb::TaskExecutor executor{workers.scheduler, workers.account};
  const duckdb::TaskScheduler::BlockingScope blocking;
  const auto tasks = std::min(std::max<size_t>(workers.threads, 1),
                              plan.Units().size());
  for (size_t task = 0; task != tasks; ++task) {
    executor.ScheduleTask(duckdb::make_uniq<UnitTask>(executor, run));
  }
  executor.AwaitTasks();
  return !run.Failed();
}

bool ExecuteMerge(duckdb::ClientContext& context, MergePlan& plan) {
  SDB_IF_FAILURE("irs::ExecuteMerge") { return false; }
  const auto threads = plan.Workers().threads;
  StatementRun run{plan, threads};
  auto root = duckdb::make_uniq<LogicalMergeWork>(run, threads);
  root->ResolveOperatorTypes();
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  const auto result = context.Query(
    duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)),
    parameters);
  if (result->HasError()) {
    result->ThrowError();
  }
  return !run.failed;
}

WrittenSegment MergeSegments(std::shared_ptr<const SegmentDirectory> directory,
                             uint64_t id, MergeDocMap& doc_map,
                             const SegmentWriterOptions& options,
                             duckdb::shared_ptr<duckdb::DedicatedPool> pool,
                             const MergeProgress& progress,
                             MergeProfile* profile, bool presorted) {
  return Merge(std::move(directory), id, doc_map, options, progress, profile,
               presorted, [&](MergePlan& plan) {
                 return plan.Prepare(std::move(pool)) && ExecuteMerge(plan);
               });
}

WrittenSegment MergeSegments(duckdb::ClientContext& context,
                             std::shared_ptr<const SegmentDirectory> directory,
                             uint64_t id, MergeDocMap& doc_map,
                             const SegmentWriterOptions& options,
                             const MergeProgress& progress,
                             MergeProfile* profile, bool presorted) {
  return Merge(std::move(directory), id, doc_map, options, progress, profile,
               presorted, [&](MergePlan& plan) {
                 return plan.Prepare(MergeWorkersOf(context)) &&
                        ExecuteMerge(context, plan);
               });
}

}  // namespace irs
