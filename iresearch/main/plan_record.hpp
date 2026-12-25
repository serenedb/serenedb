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

#include <atomic>
#include <memory>
#include <thread>
#include <utility>

namespace sdb::catalog {

class PlanUses;

}  // namespace sdb::catalog
namespace duckdb {

class PlanRecord final {
 public:
  explicit operator bool() const noexcept { return Get(); }
  sdb::catalog::PlanUses* operator->() const noexcept { return Get(); }
  sdb::catalog::PlanUses& operator*() const noexcept { return *Get(); }

  std::shared_ptr<sdb::catalog::PlanUses> Swap(
    std::shared_ptr<sdb::catalog::PlanUses> uses) noexcept {
    _uses.swap(uses);
    _planner.store(_uses ? std::this_thread::get_id() : std::thread::id{},
                   std::memory_order_relaxed);
    return uses;
  }

 private:
  sdb::catalog::PlanUses* Get() const noexcept {
    const auto planner = _planner.load(std::memory_order_relaxed);
    return planner != std::thread::id{} &&
               planner == std::this_thread::get_id()
             ? _uses.get()
             : nullptr;
  }

  std::atomic<std::thread::id> _planner;
  std::shared_ptr<sdb::catalog::PlanUses> _uses;
};

}  // namespace duckdb
