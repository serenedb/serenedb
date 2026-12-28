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

#include <absl/synchronization/notification.h>
#include <absl/time/time.h>

#include <chrono>
#include <cstddef>
#include <type_traits>
#include <utility>

#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "server/network/io/asio_ns.hpp"
#include "server/network/io/thread_pool.hpp"

namespace irs::network {

struct Waited {
  asio_ns::error_code ec;
  size_t bytes = 0;
  bool timed_out = false;
};

template<typename Executor, typename Arm, typename Cancel, typename Deadline>
  requires std::is_invocable_r_v<std::chrono::steady_clock::time_point,
                                 Deadline&>
Waited AwaitIo(const Executor& executor, Arm&& arm, Cancel&& cancel,
               Deadline&& deadline) {
  using Clock = std::chrono::steady_clock;
  SDB_ASSERT(!IoThreadPool::OnIoThread());
  struct Completion {
    absl::Notification done;
    Waited waited;
  } completion;
  arm([&completion](const asio_ns::error_code& ec, size_t bytes) {
    completion.waited.ec = ec;
    completion.waited.bytes = bytes;
    completion.done.Notify();
  });
  duckdb::TaskScheduler::BlockingScope blocking;
  for (auto until = deadline();;) {
    if (until == Clock::time_point::max()) {
      completion.done.WaitForNotification();
      return completion.waited;
    }
    if (completion.done.WaitForNotificationWithTimeout(
          absl::FromChrono(until - Clock::now()))) {
      return completion.waited;
    }
    until = deadline();
    if (until <= Clock::now()) {
      break;
    }
  }
  absl::Notification cancelled;
  asio_ns::post(executor, [&] {
    cancel();
    cancelled.Notify();
  });
  cancelled.WaitForNotification();
  completion.done.WaitForNotification();
  if (completion.waited.ec == asio_ns::error::operation_aborted) {
    completion.waited.timed_out = true;
    completion.waited.ec = asio_ns::error::timed_out;
  }
  return completion.waited;
}

template<typename Executor, typename Arm, typename Cancel>
Waited AwaitIo(const Executor& executor, Arm&& arm, Cancel&& cancel,
               std::chrono::steady_clock::time_point deadline) {
  return AwaitIo(executor, std::forward<Arm>(arm), std::forward<Cancel>(cancel),
                 [deadline] { return deadline; });
}

}  // namespace irs::network
