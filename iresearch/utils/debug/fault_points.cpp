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

#include "iresearch/utils/debug/fault_points.hpp"

#ifdef SDB_FAULT_INJECTION

#include <atomic>

#include "absl/algorithm/container.h"
#include "absl/base/no_destructor.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

struct Registry {
  absl::Mutex lock;
  irs::containers::FlatHashSet<std::string> armed ABSL_GUARDED_BY(lock);
  uint64_t clears ABSL_GUARDED_BY(lock) = 0;
  std::atomic<bool> any{false};

  void Refresh() ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    any.store(!armed.empty(), std::memory_order_relaxed);
  }
};

Registry& GetRegistry() {
  static absl::NoDestructor<Registry> registry;
  return *registry;
}

bool IsValueOf(std::string_view armed, std::string_view name) {
  return armed.starts_with(name) && armed.substr(name.size()).starts_with('=');
}

}  // namespace

bool FaultPoints::Armed(std::string_view name) noexcept {
  auto& registry = GetRegistry();
  if (!registry.any.load(std::memory_order_relaxed)) {
    return false;
  }
  const absl::ReaderMutexLock guard(&registry.lock);
  return registry.armed.contains(name);
}

std::optional<std::string> FaultPoints::ArmedValue(std::string_view name) {
  auto& registry = GetRegistry();
  if (!registry.any.load(std::memory_order_relaxed)) {
    return std::nullopt;
  }
  const absl::ReaderMutexLock guard(&registry.lock);
  const auto it = absl::c_find_if(
    registry.armed,
    [&](const std::string& armed) { return IsValueOf(armed, name); });
  if (it == registry.armed.end()) {
    return std::nullopt;
  }
  return it->substr(name.size() + 1);
}

bool FaultPoints::Arm(std::string_view name) {
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  if (registry.armed.contains(name)) {
    return false;
  }
  if (const auto eq = name.find('='); eq != std::string_view::npos) {
    absl::erase_if(registry.armed, [&](const std::string& armed) {
      return IsValueOf(armed, name.substr(0, eq));
    });
  }
  registry.armed.emplace(name);
  registry.Refresh();
  return true;
}

bool FaultPoints::Disarm(std::string_view name) {
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  const auto removed =
    registry.armed.erase(name) +
    absl::erase_if(registry.armed, [&](const std::string& armed) {
      return IsValueOf(armed, name);
    });
  registry.Refresh();
  return removed != 0;
}

void FaultPoints::Clear() noexcept {
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  registry.armed.clear();
  registry.clears++;
  registry.Refresh();
}

std::vector<std::string> FaultPoints::List() {
  auto& registry = GetRegistry();
  std::vector<std::string> names;
  {
    const absl::ReaderMutexLock guard(&registry.lock);
    names.assign(registry.armed.begin(), registry.armed.end());
  }
  absl::c_sort(names);
  return names;
}

void FaultPoints::WaitWhileArmed(std::string_view name) {
  if (!Armed(name)) {
    return;
  }
  TaskScheduler::BlockingScope blocking;
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  const auto disarmed = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry.lock) {
    return !registry.armed.contains(name);
  };
  registry.lock.Await(absl::Condition(&disarmed));
}

void FaultPoints::ParkOnce(std::string_view name) {
  if (!Armed(name)) {
    return;
  }
  TaskScheduler::BlockingScope blocking;
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  if (registry.armed.erase(name) == 0) {
    return;
  }
  registry.armed.emplace(absl::StrCat(name, ":parked"));
  const auto release = absl::StrCat(name, ":release");
  const auto clears = registry.clears;
  const auto released = [&]() ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry.lock) {
    return registry.clears != clears || registry.armed.contains(release);
  };
  registry.lock.Await(absl::Condition(&released));
  registry.armed.erase(release);
  registry.Refresh();
}

}  // namespace duckdb

#endif
