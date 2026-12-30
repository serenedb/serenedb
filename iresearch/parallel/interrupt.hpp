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

#pragma once

#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <memory>
#include <span>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/operator_result_type.hpp"
#include "iresearch/parallel/task.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

//! InterruptMode specifies how operators should block/unblock, note that this
//! will happen transparently to the operator, as the operator only needs to
//! return a BLOCKED result and call the callback using the InterruptState.
//! NO_INTERRUPTS: No blocking mode is specified, an error will be thrown when
//! the operator blocks. Should only be used
//!                when manually calling operators of which is known they will
//!                never block.
//! TASK:          A weak pointer to a task is provided. On the callback, this
//! task will be signalled. If the Task has
//!                been deleted, this callback becomes a NOP. This is the
//!                preferred way to await blocked pipelines.
//! BLOCKING:     The caller has blocked awaiting some synchronization primitive
//! to wait for the callback.
enum class InterruptMode : uint8_t {
  NO_INTERRUPTS,
  TASK,
  BLOCKING,
};

//! Synchronization primitive used to await a callback in
//! InterruptMode::BLOCKING.
struct InterruptDoneSignalState {
  //! Called by the callback to signal the interrupt is over
  void Signal();
  //! Await the callback signalling the interrupt is over
  void Await(InterruptListeners* interrupts = nullptr,
             absl::Duration timeout = absl::InfiniteDuration());

 private:
  absl::Mutex lock;
  bool done = false;
};

//! State required to make the callback after some asynchronous operation within
//! an operator source / sink.
class InterruptState {
 public:
  //! Default interrupt state will be set to InterruptMode::NO_INTERRUPTS and
  //! throw an error on use of Callback()
  InterruptState() : mode(InterruptMode::NO_INTERRUPTS) {}
  //! Register the task to be interrupted and set mode to InterruptMode::TASK,
  //! the preferred way to handle interrupts
  explicit InterruptState(std::weak_ptr<Task> task)
    : mode(InterruptMode::TASK), current_task(std::move(task)) {}
  //! Register signal state and set mode to InterruptMode::BLOCKING, used for
  //! code paths without Task.
  explicit InterruptState(std::weak_ptr<InterruptDoneSignalState> done_signal)
    : mode(InterruptMode::BLOCKING), signal_state(std::move(done_signal)) {}

  //! Perform the callback to indicate the Interrupt is over
  void Callback() const;

  //! Whether Callback() can be invoked, i.e. a task or signal state was
  //! registered
  bool CanCallback() const { return mode != InterruptMode::NO_INTERRUPTS; }

 protected:
  //! Current interrupt mode
  InterruptMode mode;
  //! Task ptr for InterruptMode::TASK
  std::weak_ptr<Task> current_task;
  //! Signal state for InterruptMode::BLOCKING
  std::weak_ptr<InterruptDoneSignalState> signal_state;
};

void CallbackAll(std::span<const InterruptState> interrupts);

class StateWithBlockableTasks {
 public:
  void PreventBlocking() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    can_block = false;
  }

  void StopBlocking() ABSL_LOCKS_EXCLUDED(lock);

  void ResetBlocking() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    can_block = true;
    blocked_tasks.clear();
  }

  //! Add a task to 'blocked_tasks' before returning SourceResultType::BLOCKED
  //! (must hold the lock)
  bool BlockTask(const InterruptState& interrupt_state)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    if (can_block) {
      blocked_tasks.push_back(interrupt_state);
      return true;
    }
    return false;
  }

  bool CanBlock() const ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return can_block;
  }

  //! Take the blocked tasks so their callbacks can run after releasing the lock
  std::vector<InterruptState> TakeBlockedTasks()
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    std::vector<InterruptState> result;
    result.swap(blocked_tasks);
    return result;
  }

  std::vector<InterruptState> TakeBlockedTasks(idx_t max_count)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    std::vector<InterruptState> result;
    result.reserve(std::min<idx_t>(max_count, blocked_tasks.size()));
    while (result.size() < max_count && !blocked_tasks.empty()) {
      result.push_back(std::move(blocked_tasks.back()));
      blocked_tasks.pop_back();
    }
    return result;
  }

  //! Unblock all tasks (must hold the lock)
  bool UnblockTasks() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    if (blocked_tasks.empty()) {
      return false;
    }
    CallbackAll(blocked_tasks);
    blocked_tasks.clear();
    return true;
  }

  SinkResultType BlockSink(const InterruptState& interrupt_state)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return BlockTask(interrupt_state) ? SinkResultType::BLOCKED
                                      : SinkResultType::FINISHED;
  }

  SourceResultType BlockSource(const InterruptState& interrupt_state)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    return BlockTask(interrupt_state) ? SourceResultType::BLOCKED
                                      : SourceResultType::FINISHED;
  }

  //! What a source does that found no task. This has to be decided under the
  //! same lock as the failed search, or the unblock could slip in between and
  //! no one would ever wake this task up again.
  SourceResultType BlockOrFinishSource(const InterruptState& interrupt_state,
                                       const bool more_tasks,
                                       const bool produced)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    if (!more_tasks) {
      UnblockTasks();
      return SourceResultType::FINISHED;
    }
    if (produced) {
      // The remaining tasks can only start once the other tasks of this stage
      // have finished. This task has already handed rows to the sink, which may
      // in turn be waiting for this task (e.g., a partitioned COPY cannot flush
      // until every producer has combined), so blocking here could deadlock:
      // let the tasks that are still running finish instead.
      return SourceResultType::FINISHED;
    }
    return BlockSource(interrupt_state);
  }

 public:
  //! Global lock
  mutable absl::Mutex lock;

 private:
  //! Whether we can block tasks
  std::atomic<bool> can_block = true;
  //! Tasks that are currently blocked
  mutable std::vector<InterruptState> blocked_tasks ABSL_GUARDED_BY(lock);
};

}  // namespace duckdb
