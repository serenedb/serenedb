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

#include <chrono>
#include <utility>
#include <yaclib/async/future.hpp>
#include <yaclib/async/run.hpp>

#include "iresearch/runtime/runtime.hpp"
#include "server/app/scheduler_executor.hpp"
#include "server/network/io/thread_pool.hpp"

namespace irs {

class AsyncRuntime final : public Runtime {
 public:
  static AsyncRuntime& Get() noexcept {
    return static_cast<AsyncRuntime&>(Runtime::Get());
  }

  explicit AsyncRuntime(std::vector<duckdb::ConfigurationOption> settings =
                          duckdb::LibrarySettings(),
                        void (*configure)(duckdb::RuntimeConfig&) = nullptr);
  ~AsyncRuntime() final;

  std::shared_ptr<void> CallAt(int64_t ticks,
                               absl::AnyInvocable<void()> call) final;

  network::IoThreadPool& IoPool() noexcept { return _io; }
  DuckExecutor& Background() noexcept { return _background; }

  template<typename Func>
  auto Run(Func&& func) {
    return yaclib::Run(_background, std::forward<Func>(func));
  }

  yaclib::Future<> Delay(std::chrono::steady_clock::duration duration) {
    return _io.Delay(duration);
  }

  void RequestStop() noexcept { _io.RequestStop(); }
  bool IsStopping() const noexcept { return _io.IsStopping(); }

 private:
  network::IoThreadPool _io;
  DuckExecutor _background;
};

}  // namespace irs
