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

#pragma once

#include <vector>

#include "iresearch/common/atomic.hpp"
#include "iresearch/common/common.hpp"
#include "iresearch/execution/executor.hpp"

namespace duckdb {

class Executor;
class Task;

class Event : public std::enable_shared_from_this<Event> {
 public:
  explicit Event(Executor& executor);
  virtual ~Event() = default;

 public:
  virtual void Schedule() = 0;
  //! Whether an event with no scheduled tasks should automatically finish after
  //! scheduling
  virtual bool AutoFinishWithoutTasks() const { return true; }
  //! Called right after the event is finished
  virtual void FinishEvent() {}
  //! Called after the event is entirely finished
  virtual void FinalizeFinish() {}

  void FinishTask();
  void Finish();

  void AddDependency(Event& event);
  bool HasDependencies() const { return total_dependencies != 0; }
  bool HasTasks() const { return total_tasks != 0; }
  const std::vector<std::reference_wrapper<Event>>& GetParentsVerification()
    const;

  void CompleteDependency();

  void SetTasks(std::vector<std::shared_ptr<Task>> tasks);

  void InsertEvent(std::shared_ptr<Event> replacement_event);
  std::shared_ptr<Event> LastInsertedEvent() const;

  bool IsFinished() const { return finished; }

  virtual void PrintPipeline() {}

  ClientContext& GetClientContext();

  template<typename TARGET>
  TARGET& Cast() {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<TARGET&>(*this);
  }
  template<typename TARGET>
  const TARGET& Cast() const {
    DynamicCastCheck<TARGET>(this);
    return reinterpret_cast<const TARGET&>(*this);
  }

 protected:
  Executor& executor;
  //! The current threads working on the event
  std::atomic<idx_t> finished_tasks;
  //! The maximum amount of threads that can work on the event
  std::atomic<idx_t> total_tasks;

  //! The amount of completed dependencies
  //! The event can only be started after the dependencies have finished
  //! executing
  std::atomic<idx_t> finished_dependencies;
  //! The total amount of dependencies
  idx_t total_dependencies;

  //! The events that depend on this event to run
  std::vector<std::weak_ptr<Event>> parents;
  //! Raw pointers to the parents (used for verification only)
  std::vector<std::reference_wrapper<Event>> parents_raw;

  //! Whether or not the event is finished executing
  std::atomic<bool> finished;
};

}  // namespace duckdb
