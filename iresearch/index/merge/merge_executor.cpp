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

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <cstdint>
#include <duckdb/common/fault_points.hpp>
#include <duckdb/execution/physical_operator.hpp>
#include <duckdb/execution/physical_operator_states.hpp>
#include <duckdb/execution/physical_plan_generator.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/query_result.hpp>
#include <duckdb/parallel/task_scheduler.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_extension_operator.hpp>
#include <duckdb/storage/temporary_memory_manager.hpp>
#include <utility>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/merge/merge_admission.hpp"
#include "iresearch/index/merge/merge_work.hpp"
#include "iresearch/index/segment.hpp"
#include "iresearch/utils/assert.hpp"

namespace irs {
namespace {

bool Shuffled() {
  SDB_IF_FAILURE("irs::ExecuteMerge::Shuffle") { return true; }
  return false;
}

size_t MergeThreads(duckdb::ClientContext& context, const MergePlan& plan) {
  return plan.Stage() == MergeStage::Setup
           ? std::max<size_t>(duckdb::TaskScheduler::QueryThreads(context), 1)
           : plan.Threads();
}

std::unique_ptr<MergeUnitItem> StartStageUnit(MergePlan& plan, StageUnit unit,
                                              size_t threads) {
  switch (unit.stage) {
    case MergeStage::Setup:
      return plan.StartSetupUnit(threads);
    case MergeStage::Prep:
      return plan.StartPrepUnit(unit.unit);
    case MergeStage::Work:
      return plan.StartUnit(unit.unit);
  }
  SDB_UNREACHABLE();
}

struct MergeWorkGlobalState final : duckdb::GlobalSourceState {
  MergeWorkGlobalState(duckdb::ClientContext& context, StatementRun& run)
    : run{run},
      reservation{
        duckdb::TemporaryMemoryManager::Get(context).Register(context)},
      admission{
        MergeAdmission::Get(duckdb::DatabaseInstance::GetDatabase(context))},
      waker{std::make_shared<MergeWaker>(*this)} {
    run.plan.Memory().SetGrow(
      [&context, &state = *reservation](uint64_t demand) {
        state.SetRemainingSizeAndUpdateReservation(
          context, std::max<uint64_t>(demand, state.GetRemainingSize()));
        return state.GetReservation();
      });
  }

  ~MergeWorkGlobalState() final {
    auto& memory = run.plan.Memory();
    memory.SetGrow(nullptr);
    waker->Detach();
    admission->Leave(*waker, memory.Units() != 0);
  }

  duckdb::idx_t MaxThreads() final { return run.threads; }

  StatementRun& run;
  duckdb::unique_ptr<duckdb::TemporaryMemoryState> reservation;
  duckdb::shared_ptr<MergeAdmission> admission;
  std::shared_ptr<MergeWaker> waker;
};

struct MergeWorkLocalState final : duckdb::LocalSourceState {
  std::unique_ptr<MergeUnitItem> item;
  StageUnit unit;
  uint64_t memory = 0;
};

using Guard = duckdb::annotated_lock_guard<duckdb::annotated_mutex>;

void FinishUnit(MergeWorkGlobalState& global, StageUnit unit, uint64_t memory,
                bool ok) {
  {
    Guard guard{global.lock};
    global.run.stages.Finish(unit);
    auto& merge_memory = global.run.plan.Memory();
    merge_memory.Close(memory);
    if (merge_memory.Units() == 0) {
      global.admission->Close();
    }
    if (!ok) {
      global.run.failed = true;
      global.run.plan.Abort();
    }
    global.UnblockTasks();
  }
  global.admission->Wake();
}

class PhysicalMergeWork final : public duckdb::PhysicalOperator {
 public:
  PhysicalMergeWork(duckdb::PhysicalPlan& physical_plan, StatementRun& run)
    : duckdb::PhysicalOperator{physical_plan,
                               duckdb::PhysicalOperatorType::EXTENSION,
                               {duckdb::LogicalType::BIGINT},
                               0},
      _run{run} {}

  bool IsSource() const final { return true; }
  bool ParallelSource() const final { return true; }
  duckdb::OrderPreservationType SourceOrder() const final {
    return duckdb::OrderPreservationType::NO_ORDER;
  }

  duckdb::unique_ptr<duckdb::GlobalSourceState> GetGlobalSourceState(
    duckdb::ClientContext& context) const final {
    return duckdb::make_uniq<MergeWorkGlobalState>(context, _run);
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
};

duckdb::SourceResultType PhysicalMergeWork::GetDataInternal(
  duckdb::ExecutionContext& context, duckdb::DataChunk&,
  duckdb::OperatorSourceInput& input) const {
  auto& global = input.global_state.Cast<MergeWorkGlobalState>();
  auto& local = input.local_state.Cast<MergeWorkLocalState>();
  if (!local.item) {
    Guard guard{global.lock};
    if (_run.failed || _run.stages.Done()) {
      return duckdb::SourceResultType::FINISHED;
    }
    const auto next = _run.stages.Pick();
    if (!next) {
      SDB_ASSERT(_run.stages.Running());
      if (!_run.stages.Running()) [[unlikely]] {
        _run.failed = true;
        return duckdb::SourceResultType::FINISHED;
      }
      return global.BlockSource(input.interrupt_state);
    }
    auto& memory = _run.plan.Memory();
    if (const auto demand =
          memory.Demand(_run.stages.Memory(*next), _run.threads);
        demand != 0) {
      global.reservation->SetRemainingSizeAndUpdateReservation(context.client,
                                                               demand);
    } else {
      global.reservation->SetZero();
    }
    memory.SetReservation(global.reservation->GetReservation());
    SDB_IF_FAILURE("irs::ExecuteMerge::NoMemory") { memory.SetReservation(0); }
    const bool idle = memory.Units() == 0;
    auto unit = _run.stages.Pick(
      [&](uint64_t bytes) { return memory.Within(bytes); });
    const bool fits = static_cast<bool>(unit);
    if (!idle && !fits) {
      global.admission->Park(global.waker);
      return global.BlockSource(input.interrupt_state);
    }
    if (idle && !global.admission->Admit(global.waker, fits)) {
      return global.BlockSource(input.interrupt_state);
    }
    if (!fits) {
      unit = next;
    }
    _run.stages.Start(*unit);
    local.unit = *unit;
    local.memory = _run.stages.Memory(*unit);
    memory.Open(local.memory);
  }
  absl::Cleanup failed = [&]() noexcept {
    FinishUnit(global, local.unit, local.memory, false);
  };
  if (!local.item) {
    local.item = StartStageUnit(_run.plan, local.unit, _run.threads);
  }
  const bool more = local.item->Step();
  std::move(failed).Cancel();
  if (_run.plan.Memory().TakeReleased()) {
    {
      Guard guard{global.lock};
      global.UnblockTasks();
    }
    global.admission->Wake();
  }
  if (more) {
    return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }
  const bool ok = !local.item->Failed();
  local.item.reset();
  FinishUnit(global, local.unit, local.memory, ok);
  return ok ? duckdb::SourceResultType::HAVE_MORE_OUTPUT
            : duckdb::SourceResultType::FINISHED;
}

class LogicalMergeWork final : public duckdb::LogicalExtensionOperator {
 public:
  explicit LogicalMergeWork(StatementRun& run) noexcept : _run{run} {}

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
    return planner.Make<PhysicalMergeWork>(_run);
  }

 private:
  StatementRun& _run;
};

duckdb::unique_ptr<duckdb::QueryResult> SubmitMerge(
  duckdb::ClientContext& context, StatementRun& run) {
  SDB_IF_FAILURE("irs::ExecuteMerge") { return nullptr; }
  auto root = duckdb::make_uniq<LogicalMergeWork>(run);
  root->ResolveOperatorTypes();
  duckdb::QueryParameters parameters;
  parameters.result_eagerness = duckdb::ResultEagerness::FORCED;
  return context.Submit(
    duckdb::make_uniq<duckdb::LogicalPlanStatement>(std::move(root)),
    parameters);
}

bool CollectMerge(duckdb::QueryResult* result, const StatementRun& run) {
  if (!result) {
    return false;
  }
  result->Complete();
  if (result->HasError()) {
    result->ThrowError();
  }
  return !run.failed;
}

}  // namespace

StatementRun::StatementRun(duckdb::ClientContext& context, MergePlan& plan)
  : plan{plan},
    threads{MergeThreads(context, plan)},
    stages{plan, threads, Shuffled()} {}

RunningMerge::RunningMerge(duckdb::ClientContext& context,
                           std::shared_ptr<const SegmentDirectory> directory,
                           uint64_t id, MergeDocMap& doc_map,
                           const SegmentWriterOptions& options,
                           const MergeProgress& progress, bool presorted)
  : _directory{std::move(directory)},
    _id{id},
    _tracker{_directory->Fs(), _directory->Root(), FileName(id), 0,
             _directory->Released()},
    _plan{_directory, _tracker, doc_map, options, progress, presorted},
    _run{context, _plan},
    _result{SubmitMerge(context, _run)} {}

RunningMerge::~RunningMerge() {
  _plan.Abort();
  _result.reset();
  if (!_merged) {
    _tracker.Remove();
  }
}

void RunningMerge::OnFinished(std::function<void()> callback) {
  if (!_result) {
    callback();
    return;
  }
  _result->OnFinished(std::move(callback));
}

WrittenSegment RunningMerge::Finish() {
  if (!CollectMerge(_result.get(), _run)) {
    return {};
  }
  WrittenSegment written{
    .segment = OpenWritten(_directory, _tracker, _id, _plan.Docs(),
                           _plan.TakeColumns(), _plan.TakeInputs(), {}),
  };
  _merged = true;
  return written;
}

bool ExecuteMerge(duckdb::ClientContext& context, MergePlan& plan) {
  StatementRun run{context, plan};
  const auto result = SubmitMerge(context, run);
  return CollectMerge(result.get(), run);
}

WrittenSegment MergeSegments(duckdb::ClientContext& context,
                             std::shared_ptr<const SegmentDirectory> directory,
                             uint64_t id, MergeDocMap& doc_map,
                             const SegmentWriterOptions& options,
                             const MergeProgress& progress,
                             MergeProfile* profile, bool presorted) {
  RunningMerge merge{context, std::move(directory), id, doc_map, options,
                     progress, presorted};
  const absl::Cleanup report = [&merge, profile]() noexcept {
    if (profile) {
      *profile = merge.Profile();
    }
  };
  return merge.Finish();
}

}  // namespace irs
