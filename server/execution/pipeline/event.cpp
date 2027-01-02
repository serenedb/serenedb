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

#include "server/execution/pipeline/event.hpp"

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/pipeline/executor.hpp"

namespace duckdb {

void Event::CompleteDependency() {
  idx_t current_finished = ++finished_dependencies;
  D_ASSERT(current_finished <= total_dependencies);
  if (current_finished == total_dependencies) {
    // all dependencies have been completed: schedule the event
    D_ASSERT(total_tasks == 0);
    Schedule();
    if (total_tasks == 0 && AutoFinishWithoutTasks()) {
      Finish();
    }
  }
}

void Event::Finish() {
  D_ASSERT(!finished);
  FinishEvent();
  finished = true;
  // finished processing the pipeline, now we can schedule pipelines that depend
  // on this pipeline
  for (auto& parent_entry : parents) {
    auto parent = parent_entry.lock();
    if (!parent) {
      continue;
    }
    // mark a dependency as completed for each of the parents
    parent->CompleteDependency();
  }
  FinalizeFinish();
}

void Event::AddDependency(Event& event) {
  total_dependencies++;
  event.parents.push_back(std::weak_ptr<Event>(shared_from_this()));
#ifdef DEBUG
  event.parents_raw.emplace_back(*this);
#endif
}

const std::vector<std::reference_wrapper<Event>>&
Event::GetParentsVerification() const {
  D_ASSERT(parents.size() == parents_raw.size());
  return parents_raw;
}

void Event::FinishTask() {
  D_ASSERT(finished_tasks.load() < total_tasks.load());
  idx_t current_finished = ++finished_tasks;
  idx_t current_tasks = total_tasks;
  D_ASSERT(current_finished <= current_tasks);
  if (current_finished == current_tasks) {
    Finish();
  }
}

void Event::InsertEvent(std::shared_ptr<Event> replacement_event) {
  replacement_event->parents = std::move(parents);
#ifdef DEBUG
  replacement_event->parents_raw = std::move(parents_raw);
#endif
  replacement_event->AddDependency(*this);
  executor.AddEvent(std::move(replacement_event));
}

std::shared_ptr<Event> Event::LastInsertedEvent() const {
  std::shared_ptr<Event> last;
  for (auto event = this; !event->parents.empty(); event = last.get()) {
    last = event->parents.back().lock();
    if (!last) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                      ERR_MSG(irs::pg::kCanceledByUser));
    }
  }
  return last;
}

void Event::SetTasks(std::vector<std::shared_ptr<Task>> tasks) {
  auto& ts = irs::Runtime::Get().Scheduler();
  D_ASSERT(total_tasks == 0);
  D_ASSERT(!tasks.empty());
  this->total_tasks = tasks.size();
  if (!executor.TrySubmitInlineTask(tasks[0])) {
    ts.ScheduleTasks(executor.GetToken(), tasks);
    return;
  }
  ts.ScheduleConcurrentTasks(executor.GetToken(), std::span(tasks).subspan(1));
}

void Event::AddTasks(std::vector<std::shared_ptr<Task>> tasks) {
  D_ASSERT(finished_tasks.load() < total_tasks.load());
  total_tasks += tasks.size();
  irs::Runtime::Get().Scheduler().ScheduleConcurrentTasks(executor.GetToken(),
                                                          tasks);
}

}  // namespace duckdb
