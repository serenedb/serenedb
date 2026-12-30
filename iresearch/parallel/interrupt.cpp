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

#include <absl/synchronization/mutex.h>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sync/atomic.hpp"

namespace duckdb {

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
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Callback made on InterruptState without valid "
                            "interrupt mode specified"));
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

void InterruptDoneSignalState::Await(InterruptListeners* interrupts,
                                     absl::Duration timeout) {
  InterruptFlag interrupted{interrupts, lock};
  const auto ended = [&] { return done || interrupted.Raised(); };
  TaskScheduler::BlockingScope blocking;
  lock.LockWhenWithTimeout(absl::Condition(&ended), timeout);
  done = false;
  lock.Unlock();
}

}  // namespace duckdb
