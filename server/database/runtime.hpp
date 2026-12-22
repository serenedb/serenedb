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
#include "server/database/engine.hpp"
#include "server/network/io_thread_pool.hpp"
#include "server/database/scheduler_executor.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include <utility>
#include <yaclib/async/future.hpp>
#include <yaclib/async/run.hpp>

namespace irs {

class Runtime final {
 public:
  static Runtime& Get() noexcept {
    SDB_ASSERT(gInstance);
    return *gInstance;
  }

  explicit Runtime(void (*configure)(duckdb::DBConfig&) = nullptr);
  ~Runtime();

  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;

  duckdb::DatabaseInstance& Db() noexcept { return *_db; }
  std::unique_ptr<duckdb::Connection> CreateConnection();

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
  inline static Runtime* gInstance = nullptr;

  network::IoThreadPool _io;
  std::shared_ptr<duckdb::DatabaseInstance> _db;
  DuckExecutor _background;
};

}  // namespace irs
