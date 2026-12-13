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
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_thread_pool.hpp>
#include <iresearch/parallel/task_scheduler.hpp>
#include <iresearch/utils/assert.hpp>

namespace irs::network {

struct Waited {
  asio_ns::error_code ec;
  size_t bytes = 0;
  bool timed_out = false;
};

template<typename Executor, typename Arm, typename Cancel>
Waited AwaitIo(const Executor& executor, Arm&& arm, Cancel&& cancel,
               std::chrono::steady_clock::time_point deadline) {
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
  if (deadline == std::chrono::steady_clock::time_point::max()) {
    completion.done.WaitForNotification();
  } else if (!completion.done.WaitForNotificationWithTimeout(
               absl::FromChrono(deadline - std::chrono::steady_clock::now()))) {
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
  }
  return completion.waited;
}

}  // namespace irs::network
