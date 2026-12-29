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

#pragma once

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/parallel/interrupt.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/context.hpp"
#include "server/execution/operator_states.hpp"
#include "server/execution/progress_data.hpp"

namespace duckdb {

template<typename Stage>
struct StagedTask {
  idx_t group = 0;
  idx_t index = 0;
  Stage stage = Stage::DONE;
};

template<typename Stage>
struct StagedGroup {
  idx_t size = 0;
  std::array<idx_t, std::to_underlying(Stage::DONE)> tasks = {};
};

template<typename Stage>
class StagedTasks {
 public:
  using Task = StagedTask<Stage>;
  using Group = StagedGroup<Stage>;

  StagedTasks() = default;

  explicit StagedTasks(std::span<const Group> groups) {
    _groups.reserve(groups.size());
    _open.reserve(groups.size());
    for (const auto& group : groups) {
      _open.push_back(_groups.size());
      _groups.push_back({.tasks = group.tasks});
      Open(_groups.back());
      for (size_t stage = 0; stage < group.tasks.size(); ++stage) {
        _total[stage] += group.tasks[stage];
        _unstarted += group.tasks[stage];
      }
    }
    absl::c_sort(_open, [&](idx_t lhs, idx_t rhs) {
      return groups[lhs].size != groups[rhs].size
               ? groups[lhs].size < groups[rhs].size
               : lhs < rhs;
    });
  }

  idx_t MostAtOnce() const { return _most_at_once; }

  idx_t Running() const { return _running; }

  idx_t Total(Stage stage) const { return _total[std::to_underlying(stage)]; }

  bool HasMore() const { return _unstarted != 0; }

  void Stop() { _unstarted = 0; }

  std::optional<Task> Next(const std::optional<Task>& last) {
    if (!HasMore()) {
      return std::nullopt;
    }
    if (last) {
      if (const auto task = Take(last->group)) {
        return task;
      }
    }
    for (; !_open.empty(); _open.pop_back()) {
      if (const auto task = Take(_open.back())) {
        return task;
      }
    }
    return std::nullopt;
  }

  struct Finished {
    idx_t new_tasks = 0;
    bool last_of_stage = false;
  };

  Finished Finish(const Task& task) {
    auto& group = _groups[task.group];
    SDB_ASSERT(group.stage == std::to_underlying(task.stage));
    --_running;
    if (++group.finished != group.count) {
      CountMostAtOnce(group);
      return {};
    }
    ++group.stage;
    Open(group);
    if (group.count) {
      _open.push_back(task.group);
    }
    return {.new_tasks = group.count, .last_of_stage = true};
  }

 private:
  struct GroupState {
    std::array<idx_t, std::to_underlying(Stage::DONE)> tasks;
    size_t stage = 0;
    idx_t count = 0;
    idx_t started = 0;
    idx_t finished = 0;
    idx_t most_later = 0;
    idx_t most_at_once = 0;
  };

  void Open(GroupState& group) {
    while (group.stage < group.tasks.size() && !group.tasks[group.stage]) {
      ++group.stage;
    }
    const auto stages = std::span{group.tasks}.subspan(group.stage);
    group.count = stages.empty() ? 0 : stages.front();
    group.most_later =
      stages.size() < 2 ? 0 : *absl::c_max_element(stages.subspan(1));
    group.started = 0;
    group.finished = 0;
    CountMostAtOnce(group);
  }

  void CountMostAtOnce(GroupState& group) {
    const auto most = std::max(group.count - group.finished, group.most_later);
    _most_at_once -= std::exchange(group.most_at_once, most);
    _most_at_once += most;
  }

  std::optional<Task> Take(idx_t group_idx) {
    auto& group = _groups[group_idx];
    if (group.started == group.count) {
      return std::nullopt;
    }
    --_unstarted;
    ++_running;
    return Task{
      .group = group_idx,
      .index = group.started++,
      .stage = Stage(group.stage),
    };
  }

  std::vector<GroupState> _groups;
  std::vector<idx_t> _open;
  std::array<idx_t, std::to_underlying(Stage::DONE)> _total = {};
  idx_t _unstarted = 0;
  idx_t _running = 0;
  idx_t _most_at_once = 0;
};

template<typename Stage>
struct StagedLocalSourceState : public LocalSourceState {
  std::optional<StagedTask<Stage>> task;
  TaskProgressTracker task_progress;
  bool busy = false;
};

template<typename Stage>
class StagedGlobalSourceState : public GlobalSourceState {
 public:
  using Tasks = StagedTasks<Stage>;
  using Task = Tasks::Task;
  using Group = Tasks::Group;

  idx_t MaxThreads() final ABSL_LOCKS_EXCLUDED(lock) {
    absl::MutexLock guard(lock);
    return tasks.MostAtOnce();
  }

  ProgressData GetProgress() const ABSL_LOCKS_EXCLUDED(lock) {
    idx_t total = 0;
    {
      absl::MutexLock guard(lock);
      for (size_t i = 0; i < std::to_underlying(Stage::DONE); ++i) {
        total += tasks.Total(Stage(i)) * WeightOf(Stage(i));
      }
    }
    if (!total) {
      ProgressData unknown;
      unknown.SetInvalid();
      return unknown;
    }
    return task_progress.GetProgress(total);
  }

  template<typename Local>
  SourceResultType GetData(ExecutionContext& context, DataChunk& chunk,
                           Local& local, InterruptState& interrupt)
    ABSL_LOCKS_EXCLUDED(lock) {
    while (chunk.size() == 0) {
      const bool starts = !local.busy;
      if (starts) {
        if (local.task) {
          local.FinishTask();
        }
        const auto result = NextTask(local, interrupt);
        if (result != SourceResultType::HAVE_MORE_OUTPUT) {
          return result;
        }
      }
      absl::Cleanup stop = [&] {
        absl::MutexLock guard(lock);
        tasks.Stop();
      };
      if (starts) {
        local.task_progress.Start(WeightOf(local.task->stage));
        local.StartTask();
      }
      local.busy = local.ExecuteTask(context, chunk, interrupt);
      if (!local.busy) {
        local.task_progress.Finish(task_progress);
      }
      std::move(stop).Cancel();
    }
    return SourceResultType::HAVE_MORE_OUTPUT;
  }

  ABSL_CACHELINE_ALIGNED TaskProgress task_progress;

 protected:
  virtual idx_t WeightOf(Stage) const { return 1; }
  virtual void StageFinished(const Task&) {}

  ABSL_CACHELINE_ALIGNED Tasks tasks ABSL_GUARDED_BY(lock);

 private:
  SourceResultType NextTask(StagedLocalSourceState<Stage>& local,
                            const InterruptState& interrupt)
    ABSL_LOCKS_EXCLUDED(lock) {
    const auto last = std::exchange(local.task, std::nullopt);
    typename Tasks::Finished finished;
    std::vector<InterruptState> woken;
    const auto result = [&] {
      absl::MutexLock guard(lock);
      if (last) {
        finished = tasks.Finish(*last);
      }
      local.task = tasks.Next(last);
      const auto for_others = finished.new_tasks ? finished.new_tasks - 1 : 0;
      woken =
        tasks.HasMore() ? TakeBlockedTasks(for_others) : TakeBlockedTasks();
      if (local.task) {
        return SourceResultType::HAVE_MORE_OUTPUT;
      }
      const bool is_needed =
        tasks.HasMore() &&
        tasks.Running() + CountBlockedTasks() < tasks.MostAtOnce();
      return is_needed ? BlockSource(interrupt) : SourceResultType::FINISHED;
    }();
    CallbackAll(woken);
    if (finished.last_of_stage) {
      StageFinished(*last);
    }
    return result;
  }
};

}  // namespace duckdb
