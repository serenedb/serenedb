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

#include <absl/synchronization/mutex.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string_view>
#include <thread>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/io/buffer/session_memory.hpp"
#include "iresearch/io/files/file_system.hpp"
#include "iresearch/parallel/task_scheduler_token.hpp"
#include "iresearch/runtime/client_config.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/runtime/plan_reads.hpp"
#include "iresearch/runtime/query_counters.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_error.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

enum class ClientInterruptState : uint8_t {
  NOT_INTERRUPTED,
  INTERRUPTED,
  INTERRUPTS_SUPPRESSED,
};

class ClientContext {
 public:
  ClientContext();
  virtual ~ClientContext() = default;

  ClientContext(const ClientContext&) = delete;
  ClientContext& operator=(const ClientContext&) = delete;

  virtual void AddNotice(irs::pg::SqlErrorData notice);
  virtual void WarnUserNoThrow(irs::pg::SqlErrorData warning) noexcept;
  void WarnUser(std::string_view message, int errcode = ERRCODE_WARNING) {
    AddNotice(SQL_ERROR_DATA(ERR_CODE(errcode), ERR_MSG(message)));
  }
  virtual std::shared_ptr<const TimestampTzZone> TimeZone() { return nullptr; }

  void InterruptFromSignal();
  void Interrupt();
  void Terminate();
  bool IsInterrupted() const {
    return interrupt_state.load(std::memory_order_relaxed) ==
           ClientInterruptState::INTERRUPTED;
  }
  void ClearInterrupt();
  void SetDeadline(optional_idx deadline);
  optional_idx Deadline() const {
    return query_deadline.load(std::memory_order_relaxed);
  }
  void SuppressInterrupts();
  void InterruptCheck() const;
  bool InterruptPending() const;
  absl::Duration TimeLeft() const;

  template<typename F>
  void Await(const F& condition) {
    AwaitFor(condition, absl::InfiniteDuration());
  }
  template<typename F>
  bool AwaitFor(const F& condition, absl::Duration limit) {
    if (condition()) {
      return true;
    }
    auto ready = [&] { return condition() || IsInterrupted(); };
    return Block(absl::Condition{&ready}, limit);
  }
  static absl::Mutex& AwaitMutex();
  static void Notify();

  const std::shared_ptr<SchedulerAccount>& GetSchedulerAccount() const {
    return _scheduler_account;
  }
  void SetSchedulerAccount(std::shared_ptr<SchedulerAccount> account) {
    _scheduler_account = std::move(account);
  }
  Logger& GetLogger() const { return *logger; }

  PlanReads* ReadsOfPlan() const noexcept {
    return OnPlannerThread() ? _plan_reads : nullptr;
  }

  const std::shared_ptr<SessionMemory> memory;
  std::atomic<ClientInterruptState> interrupt_state{
    ClientInterruptState::NOT_INTERRUPTED};
  std::atomic<optional_idx> query_deadline{optional_idx{}};
  std::shared_ptr<Logger> logger;
  ClientConfig config;
  QueryCounters counters;
  FileSystem& file_system;
  std::unique_ptr<BufferManager> buffer_manager;

 protected:
  explicit ClientContext(FileSystem& files);

  void RecordReads(PlanReads* reads) noexcept;
  bool OnPlannerThread() const noexcept {
    const auto planner = _planner.load(std::memory_order_relaxed);
    return planner != std::thread::id{} &&
           planner == std::this_thread::get_id();
  }

 private:
  bool Block(const absl::Condition& ready, absl::Duration limit);

  std::shared_ptr<SchedulerAccount> _scheduler_account;
  PlanReads* _plan_reads = nullptr;
  std::atomic<std::thread::id> _planner;
  std::atomic<bool> _terminated{false};
};

}  // namespace duckdb
