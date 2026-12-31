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

#include "iresearch/index/merge/run.hpp"

#include <absl/cleanup/cleanup.h>

#include <algorithm>
#include <utility>

#include "iresearch/index/file_names.hpp"
#include "iresearch/index/segment/segment.hpp"
#include "iresearch/io/files/disk_turns.hpp"
#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace irs {
namespace {

using Guard = absl::MutexLock;

constexpr int kRestPerWork = 10;

bool Shuffled() {
  SDB_IF_FAILURE("irs::ExecuteMerge::Shuffle") { return true; }
  return false;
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

}  // namespace

size_t MergeThreads(duckdb::ClientContext& context, const MergePlan& plan) {
  return plan.Stage() == MergeStage::Setup
           ? std::max<size_t>(duckdb::TaskScheduler::QueryThreads(context), 1)
           : plan.Threads();
}

MergeRun::MergeRun(duckdb::ClientContext& context, MergePlan& plan,
                   duckdb::StateWithBlockableTasks& blocked)
  : _plan{plan},
    _blocked{blocked},
    _threads{MergeThreads(context, plan)},
    _stages{plan, _threads, Shuffled()},
    _reservation{
      duckdb::TemporaryMemoryManager::Get(context).Register(context)},
    _admission{MergeAdmission::Get()},
    _waker{std::make_shared<MergeWaker>(blocked)} {
  _plan.Memory().Attach(context, *_reservation);
}

MergeRun::~MergeRun() {
  auto& memory = _plan.Memory();
  memory.Detach();
  _waker->Detach();
  _admission->Leave(*_waker, memory.Units() != 0);
}

void MergeRun::Finish(const Worker& worker, bool ok) {
  {
    Guard guard{_blocked.lock};
    _stages.Finish(worker.unit);
    auto& memory = _plan.Memory();
    memory.Close(worker.memory);
    if (memory.Units() == 0) {
      _admission->Close();
    }
    if (!ok) {
      _plan.Abort();
    }
  }
  _waker->Wake();
  WakeSpare();
  _admission->Wake();
}

void MergeRun::Resize(bool computed) {
  if (_width == (computed ? _threads : 1)) {
    return;
  }
  {
    Guard guard{_blocked.lock};
    _width = computed ? std::min(_width + 1, _threads)
                      : std::max<size_t>(_width - 1, 1);
  }
  if (computed) {
    WakeSpare();
  }
}

void MergeRun::WakeSpare() {
  std::vector<duckdb::InterruptState> woken;
  {
    Guard guard{_blocked.lock};
    if (_plan.Aborted() || _stages.Done()) {
      woken.swap(_spare);
    } else if (_plan.Memory().Units() < _width && !_spare.empty()) {
      woken.push_back(std::move(_spare.back()));
      _spare.pop_back();
    }
  }
  duckdb::CallbackAll(woken);
}

duckdb::SourceResultType MergeRun::Step(
  Worker& worker, const duckdb::InterruptState& interrupt) {
  if (!_plan.MakesWay()) {
    return Work(worker, interrupt);
  }
  const auto begin = Clock::now();
  {
    Guard guard{_blocked.lock};
    if (Rests(begin) && _admission->Park(_waker) && _plan.MakesWay()) {
      auto& memory = _plan.Memory();
      memory.Request(memory.Used());
      return _blocked.BlockSource(interrupt);
    }
    _works = true;
    _width = 1;
  }
  absl::Cleanup rest = [&]() noexcept {
    Guard guard{_blocked.lock};
    _works = false;
    _rests_until =
      std::max(_rests_until, begin) + (Clock::now() - begin) * kRestPerWork;
  };
  return Work(worker, interrupt);
}

bool MergeRun::Rests(Clock::time_point now) const {
  if (_plan.Aborted() || _stages.Done()) {
    return false;
  }
  SDB_IF_FAILURE("irs::MergeRun::Rests") { return true; }
  return _works || _rests_until > now + duckdb::DiskTurns::Last();
}

duckdb::SourceResultType MergeRun::Work(
  Worker& worker, const duckdb::InterruptState& interrupt) {
  const bool starts = !worker.item;
  if (starts) {
    Guard guard{_blocked.lock};
    if (_plan.Aborted() || _stages.Done()) {
      return duckdb::SourceResultType::FINISHED;
    }
    auto& memory = _plan.Memory();
    if (memory.Units() >= _width) {
      _spare.push_back(interrupt);
      return duckdb::SourceResultType::BLOCKED;
    }
    const auto next = _stages.Pick();
    if (!next) {
      SDB_ASSERT(_stages.Running());
      if (!_stages.Running()) [[unlikely]] {
        _plan.Abort();
        duckdb::CallbackAll(_spare);
        _spare.clear();
        return duckdb::SourceResultType::FINISHED;
      }
      return _blocked.BlockSource(interrupt);
    }
    memory.Request(memory.Demand(_stages.Memory(*next), _threads));
    SDB_IF_FAILURE("irs::ExecuteMerge::NoMemory") { memory.SetReservation(0); }
    const bool idle = memory.Units() == 0;
    auto unit =
      _stages.Pick([&](uint64_t bytes) { return memory.Within(bytes); });
    const bool fits = static_cast<bool>(unit);
    if (!idle && !fits) {
      _admission->Park(_waker);
      return _blocked.BlockSource(interrupt);
    }
    if (idle && !_admission->Admit(_waker, fits)) {
      return _blocked.BlockSource(interrupt);
    }
    if (!fits) {
      unit = next;
    }
    _stages.Start(*unit);
    worker.unit = *unit;
    worker.memory = _stages.Memory(*unit);
    memory.Open(worker.memory);
  }
  absl::Cleanup failed = [&] noexcept { Finish(worker, false); };
  if (starts) {
    WakeSpare();
    worker.item = StartStageUnit(_plan, worker.unit, _threads);
  }
  const auto begin = duckdb::TimePoint::Now();
  const auto blocked = duckdb::TaskScheduler::BlockedTicks();
  const bool more = worker.item->Step();
  std::move(failed).Cancel();
  Resize(2 * (duckdb::TaskScheduler::BlockedTicks() - blocked) <
         duckdb::TimePoint::Now() - begin);
  if (_plan.Memory().TakeReleased()) {
    _waker->Wake();
    _admission->Wake();
  }
  if (more) {
    return duckdb::SourceResultType::HAVE_MORE_OUTPUT;
  }
  const bool ok = !worker.item->Failed();
  worker.item.reset();
  Finish(worker, ok);
  return ok ? duckdb::SourceResultType::HAVE_MORE_OUTPUT
            : duckdb::SourceResultType::FINISHED;
}

SegmentMerge::SegmentMerge(std::shared_ptr<const SegmentDirectory> directory,
                           uint64_t id, MergeDocMap& doc_map,
                           const SegmentWriterOptions& options,
                           const MergeProgress& progress, bool presorted,
                           MergeProgress makes_way)
  : _directory{std::move(directory)},
    _id{id},
    _tracker{_directory->Fs(), _directory->Root(), FileName(id), 0,
             _directory->Released()},
    _plan{_directory,          _tracker, doc_map, options, progress, presorted,
          std::move(makes_way)} {
  SDB_IF_FAILURE("irs::ExecuteMerge") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
}

SegmentMerge::~SegmentMerge() {
  if (!_merged) {
    _tracker.Remove();
  }
}

std::optional<WrittenSegment> SegmentMerge::Finish() {
  if (_plan.Aborted()) {
    return std::nullopt;
  }
  if (_plan.Docs() == 0) {
    return WrittenSegment{};
  }
  WrittenSegment written{
    .segment = OpenWritten(_directory, _tracker, _id, _plan.Docs(),
                           _plan.TakeColumns(), _plan.TakeInputs(), {}),
  };
  _merged = true;
  return written;
}

void RunMerge(duckdb::ClientContext& context, MergePlan& plan) {
  duckdb::StateWithBlockableTasks blocked;
  MergeRun run{context, plan, blocked};
  auto workers = QueryWorkers(context);
  workers.width = run.Threads();
  ParallelFor(workers, run.Threads(), [&](size_t) {
    MergeRun::Worker worker;
    const auto woken = std::make_shared<duckdb::InterruptDoneSignalState>();
    const duckdb::InterruptState interrupt{std::weak_ptr{woken}};
    auto step = duckdb::SourceResultType::HAVE_MORE_OUTPUT;
    while (step != duckdb::SourceResultType::FINISHED) {
      step = run.Step(worker, interrupt);
      if (step == duckdb::SourceResultType::BLOCKED) {
        woken->Await(&context.GetSchedulerAccount()->interrupts,
                     context.TimeLeft());
      }
      context.InterruptCheck();
    }
  });
}

std::optional<WrittenSegment> MergeSegments(
  duckdb::ClientContext& context,
  std::shared_ptr<const SegmentDirectory> directory, uint64_t id,
  MergeDocMap& doc_map, const SegmentWriterOptions& options,
  const MergeProgress& progress, MergeProfile* profile, bool presorted) {
  SegmentMerge merge{
    std::move(directory), id, doc_map, options, progress, presorted};
  const absl::Cleanup report = [&merge, profile] noexcept {
    if (profile) {
      *profile = merge.Plan().Profile();
    }
  };
  RunMerge(context, merge.Plan());
  return merge.Finish();
}

}  // namespace irs
