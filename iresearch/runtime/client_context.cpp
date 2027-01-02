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

#include "iresearch/runtime/client_context.hpp"

#include <utility>

#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_buffer_manager.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/system/time_point.hpp"

namespace duckdb {
namespace {

ABSL_CONST_INIT absl::Mutex gAwaitMutex{absl::kConstInit};

bool DeadlinePassed(optional_idx deadline) {
  return deadline.IsValid() &&
         static_cast<idx_t>(TimePoint::Now()) >= deadline.GetIndex();
}

}  // namespace

ClientContext::ClientContext(FileSystem& files)
  : memory{std::make_shared<SessionMemory>(BufferPool::Get())},
    file_system{files},
    buffer_manager{std::make_unique<ClientBufferManager>(*this)},
    _scheduler_account{irs::Runtime::Get().Scheduler().CreateAccount(
      SchedulerClass::FOREGROUND)} {}

ClientContext::ClientContext() : ClientContext{irs::Runtime::Get().Files()} {
  logger = irs::Runtime::Get().Logs().GlobalLoggerReference();
}

void ClientContext::AddNotice(irs::pg::SqlErrorData notice) {
  if (irs::pg::IsWarning(notice)) {
    DUCKDB_LOG_WARNING(*this, notice.errmsg);
  }
}

void ClientContext::WarnUserNoThrow(irs::pg::SqlErrorData warning) noexcept {
  SDB_WARN(GENERAL, warning.errmsg);
}

void ClientContext::RecordReads(PlanReads* reads) noexcept {
  _plan_reads = reads;
  _planner.store(reads ? std::this_thread::get_id() : std::thread::id{},
                 std::memory_order_relaxed);
}

void ClientContext::InterruptFromSignal() {
  auto expected = ClientInterruptState::NOT_INTERRUPTED;
  interrupt_state.compare_exchange_strong(expected,
                                          ClientInterruptState::INTERRUPTED);
}

void ClientContext::Interrupt() {
  auto expected = ClientInterruptState::NOT_INTERRUPTED;
  if (interrupt_state.compare_exchange_strong(
        expected, ClientInterruptState::INTERRUPTED)) {
    Notify();
    _scheduler_account->interrupts.Interrupt();
  }
}

void ClientContext::Terminate() {
  _terminated = true;
  Interrupt();
}

absl::Mutex& ClientContext::AwaitMutex() { return gAwaitMutex; }

void ClientContext::Notify() { absl::MutexLock wake{gAwaitMutex}; }

void ClientContext::Block(const absl::Condition& ready) {
  TaskScheduler::BlockingScope blocking;
  while (!gAwaitMutex.AwaitWithTimeout(ready, TimeLeft()) || IsInterrupted()) {
    InterruptCheck();
  }
}

void ClientContext::Sleep(absl::Duration duration) {
  InterruptCheck();
  if (duration <= absl::ZeroDuration()) {
    return;
  }
  {
    const TaskScheduler::BlockingScope blocking;
    std::ignore = _scheduler_account->interrupts.Sleep(duration);
  }
  InterruptCheck();
}

void ClientContext::ClearInterrupt() {
  interrupt_state = ClientInterruptState::NOT_INTERRUPTED;
  _scheduler_account->interrupts.Clear();
  if (_terminated) {
    Interrupt();
  }
}

void ClientContext::SetDeadline(optional_idx deadline) {
  query_deadline.store(deadline, std::memory_order_relaxed);
  _scheduler_account->interrupts.SetDeadline(deadline);
}

void ClientContext::SuppressInterrupts() {
  interrupt_state = ClientInterruptState::INTERRUPTS_SUPPRESSED;
  SetDeadline({});
}

void ClientContext::InterruptCheck() const {
  if (IsInterrupted()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG(irs::pg::kCanceledByUser));
  }
  if (DeadlinePassed(Deadline())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_QUERY_CANCELED),
                    ERR_MSG(irs::pg::kStatementTimeout));
  }
}

bool ClientContext::InterruptPending() const {
  return IsInterrupted() || DeadlinePassed(Deadline());
}

absl::Duration ClientContext::TimeLeft() const {
  const auto deadline = Deadline();
  if (!deadline.IsValid()) {
    return absl::InfiniteDuration();
  }
  const auto left =
    static_cast<int64_t>(deadline.GetIndex()) - TimePoint::Now();
  return absl::Nanoseconds(TimePoint::ToNanos(left));
}

}  // namespace duckdb
