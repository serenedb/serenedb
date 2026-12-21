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
#include <chrono>
#include <cstdint>
#include <iresearch/network/asio_ns.hpp>
#include <iresearch/network/io_executor.hpp>
#include <iresearch/utils/containers/flat_hash_set.hpp>
#include <memory>
#include <thread>
#include <vector>
#include <yaclib/async/future.hpp>

namespace irs::network {

class IoThreadPool final {
 public:
  explicit IoThreadPool(std::uint32_t threads);
  ~IoThreadPool();

  IoThreadPool(const IoThreadPool&) = delete;
  IoThreadPool& operator=(const IoThreadPool&) = delete;

  // The worker IS its io thread's executor; a session assigned to it holds a
  // non-owning IoExecutor* and posts back via On(*_ioexec).
  IoExecutor& Next() noexcept;

  static bool OnIoThread() noexcept;

  std::uint32_t Size() const noexcept {
    return static_cast<std::uint32_t>(_workers.size());
  }

  void Start();

  yaclib::Future<> Delay(std::chrono::steady_clock::duration duration);

  void RequestStop() noexcept;
  bool IsStopping() const noexcept {
    return _stopping.load(std::memory_order_acquire);
  }

  void WaitForRunningHandlers();

  void Stop() noexcept;

 private:
  struct Worker final : IoExecutor {
    asio_ns::executor_work_guard<asio_ns::io_context::executor_type> guard{
      Context().get_executor()};
    std::jthread thread;
  };

  using Delays =
    containers::FlatHashSet<std::shared_ptr<asio_ns::steady_timer>>;

  std::vector<std::unique_ptr<Worker>> _workers;
  std::atomic<std::uint32_t> _next{0};
  std::atomic_bool _stopping = false;
  absl::Mutex _mutex;
  Delays _delays ABSL_GUARDED_BY(_mutex);
  std::uint32_t _next_delay ABSL_GUARDED_BY(_mutex) = 0;
};

}  // namespace irs::network
