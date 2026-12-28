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

#include "iresearch/parallel/interrupt.hpp"

#include <absl/algorithm/container.h>
#include <absl/synchronization/mutex.h>

#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/sync/atomic.hpp"
#include "server/execution/pipeline/executor.hpp"

namespace duckdb {

void InterruptListeners::Interrupt() {
  absl::MutexLock guard(&lock);
  interrupted = true;
  for (auto* listener : listeners) {
    listener->Interrupted();
  }
}

void InterruptListeners::Clear() {
  absl::MutexLock guard(&lock);
  interrupted = false;
}

void InterruptListeners::Listen(InterruptListener& listener) {
  absl::MutexLock guard(&lock);
  listeners.push_back(&listener);
  if (interrupted) {
    listener.Interrupted();
  }
}

void InterruptListeners::Unlisten(InterruptListener& listener) {
  absl::MutexLock guard(&lock);
  const auto it = absl::c_find(listeners, &listener);
  *it = listeners.back();
  listeners.pop_back();
}

bool InterruptListeners::Sleep(absl::Duration duration) {
  absl::MutexLock guard(&lock);
  lock.AwaitWithTimeout(absl::Condition(&interrupted), duration);
  return !interrupted;
}

InterruptState::InterruptState() : mode(InterruptMode::NO_INTERRUPTS) {}
InterruptState::InterruptState(std::weak_ptr<Task> task)
  : mode(InterruptMode::TASK), current_task(std::move(task)) {}
InterruptState::InterruptState(
  std::weak_ptr<InterruptDoneSignalState> signal_state_p)
  : mode(InterruptMode::BLOCKING), signal_state(std::move(signal_state_p)) {}

void InterruptState::Callback() const {
  if (mode == InterruptMode::TASK) {
    auto task = current_task.lock();

    if (!task) {
      return;
    }

    auto& woken = *task;
    woken.Reschedule(std::move(task));
  } else if (mode == InterruptMode::BLOCKING) {
    auto signal_state_l = signal_state.lock();

    if (!signal_state_l) {
      return;
    }

    // Signal the caller, who is currently blocked
    signal_state_l->Signal();
  } else {
    throw InternalException(
      "Callback made on InterruptState without valid interrupt mode specified");
  }
}

void CallbackAll(std::span<const InterruptState> interrupts) {
  for (auto& interrupt : interrupts) {
    interrupt.Callback();
  }
}

void StateWithBlockableTasks::StopBlocking() {
  if (!can_block) {
    return;
  }
  std::vector<InterruptState> woken_tasks;
  {
    const absl::MutexLock guard(lock);
    PreventBlocking();
    woken_tasks = TakeBlockedTasks();
  }
  CallbackAll(woken_tasks);
}

void InterruptDoneSignalState::Signal() {
  lock.Lock();
  done = true;
  lock.Unlock();
}

void InterruptDoneSignalState::Await() {
  TaskScheduler::BlockingScope blocking;
  lock.LockWhen(absl::Condition(&done));
  done = false;
  lock.Unlock();
}

}  // namespace duckdb
