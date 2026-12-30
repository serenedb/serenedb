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
#include <memory>

#include "absl/algorithm/container.h"
#include "absl/base/no_destructor.h"
#include "absl/strings/str_cat.h"
#include "absl/synchronization/mutex.h"
#include "iresearch/parallel/interrupt_listeners.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {
namespace {

struct Points {
  uint32_t database;
  irs::containers::FlatHashSet<std::string> armed;
  irs::containers::FlatHashSet<std::string> waiting;
};

struct Registry {
  absl::Mutex lock;
  irs::containers::FlatHashMap<const SchedulerAccount*, std::shared_ptr<Points>>
    scopes ABSL_GUARDED_BY(lock);
  std::atomic<bool> any{false};

  Points* Find(const SchedulerAccount* session) const
    ABSL_SHARED_LOCKS_REQUIRED(lock) {
    auto it = scopes.find(session);
    return it == scopes.end() ? nullptr : it->second.get();
  }

  Points* Waiting(uint32_t database, std::string_view name) const
    ABSL_SHARED_LOCKS_REQUIRED(lock) {
    Points* found = nullptr;
    for (const auto& [session, points] : scopes) {
      if (session && points->database == database &&
          points->waiting.contains(name)) {
        if (found) {
          return nullptr;
        }
        found = points.get();
      }
    }
    return found;
  }

  const SchedulerAccount* Owner(const SchedulerAccount* session,
                                std::string_view name) const
    ABSL_SHARED_LOCKS_REQUIRED(lock) {
    if (session) {
      if (auto* own = Find(session); own && own->armed.contains(name)) {
        return session;
      }
    }
    return nullptr;
  }

  void DropEmpty(const SchedulerAccount* session)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(lock) {
    if (auto* points = Find(session);
        points && points->armed.empty() && points->waiting.empty()) {
      scopes.erase(session);
      any.store(!scopes.empty(), std::memory_order_relaxed);
    }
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
  const auto session = TaskScheduler::CurrentAccount();
  const absl::ReaderMutexLock guard(&registry.lock);
  const auto* global = registry.Find(nullptr);
  return (global && global->armed.contains(name)) ||
         registry.Owner(session.get(), name);
}

std::optional<std::string> FaultPoints::ArmedValue(std::string_view name) {
  auto& registry = GetRegistry();
  if (!registry.any.load(std::memory_order_relaxed)) {
    return std::nullopt;
  }
  const auto session = TaskScheduler::CurrentAccount();
  const absl::ReaderMutexLock guard(&registry.lock);
  const SchedulerAccount* owner = session.get();
  for (;;) {
    if (const auto* points = registry.Find(owner)) {
      for (const auto& armed : points->armed) {
        if (IsValueOf(armed, name)) {
          return armed.substr(name.size() + 1);
        }
      }
    }
    if (!owner) {
      return std::nullopt;
    }
    owner = nullptr;
  }
}

bool FaultPoints::Arm(std::string_view name, FaultScope scope) {
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  constexpr std::string_view kRelease = ":release";
  if (scope.session && name.ends_with(kRelease)) {
    auto* points = registry.Waiting(
      scope.database, name.substr(0, name.size() - kRelease.size()));
    return points && points->armed.emplace(name).second;
  }
  auto& points = registry.scopes[scope.session];
  if (!points) {
    points = std::make_shared<Points>();
    points->database = scope.database;
    registry.any.store(true, std::memory_order_relaxed);
  }
  if (points->armed.contains(name)) {
    return false;
  }
  if (const auto eq = name.find('='); eq != std::string_view::npos) {
    absl::erase_if(points->armed, [&](const std::string& armed) {
      return IsValueOf(armed, name.substr(0, eq));
    });
  }
  points->armed.emplace(name);
  return true;
}

bool FaultPoints::Disarm(std::string_view name, FaultScope scope) {
  auto& registry = GetRegistry();
  const absl::MutexLock guard(&registry.lock);
  constexpr std::string_view kParked = ":parked";
  if (scope.session && name.ends_with(kParked)) {
    auto* points = registry.Waiting(
      scope.database, name.substr(0, name.size() - kParked.size()));
    return points && points->armed.erase(name);
  }
  auto* points = registry.Find(scope.session);
  if (!points) {
    return false;
  }
  const auto removed =
    points->armed.erase(name) +
    absl::erase_if(points->armed, [&](const std::string& armed) {
      return IsValueOf(armed, name);
    });
  registry.DropEmpty(scope.session);
  return removed != 0;
}

void FaultPoints::Clear(FaultScope scope) noexcept {
  auto& registry = GetRegistry();
  if (!registry.any.load(std::memory_order_relaxed)) {
    return;
  }
  const absl::MutexLock guard(&registry.lock);
  registry.scopes.erase(scope.session);
  registry.any.store(!registry.scopes.empty(), std::memory_order_relaxed);
}

std::vector<std::string> FaultPoints::List(FaultScope scope) {
  auto& registry = GetRegistry();
  std::vector<std::string> names;
  {
    const absl::ReaderMutexLock guard(&registry.lock);
    if (const auto* points = registry.Find(scope.session)) {
      names.assign(points->armed.begin(), points->armed.end());
    }
  }
  absl::c_sort(names);
  return names;
}

static void WaitForRelease(std::string_view name, bool once) {
  auto& registry = GetRegistry();
  if (!registry.any.load(std::memory_order_relaxed)) {
    return;
  }
  const auto session = TaskScheduler::CurrentAccount();
  const SchedulerAccount* owner;
  std::shared_ptr<Points> points;
  {
    const absl::ReaderMutexLock guard(&registry.lock);
    owner = registry.Owner(session.get(), name);
    const auto it = registry.scopes.find(owner);
    if (it == registry.scopes.end() ||
        (!owner && !it->second->armed.contains(name))) {
      return;
    }
    points = it->second;
  }
  TaskScheduler::BlockingScope blocking;
  InterruptFlag interrupted(owner ? &session->interrupts : nullptr,
                            registry.lock);
  const absl::MutexLock guard(&registry.lock);
  if (registry.Find(owner) != points.get() || !points->armed.contains(name)) {
    return;
  }
  if (once) {
    points->armed.erase(name);
  }
  const auto parked = absl::StrCat(name, ":parked");
  const auto release = absl::StrCat(name, ":release");
  if (once || owner) {
    points->armed.emplace(parked);
    points->waiting.emplace(name);
  }
  const auto released = [&] ABSL_EXCLUSIVE_LOCKS_REQUIRED(registry.lock) {
    return registry.Find(owner) != points.get() || interrupted.Raised() ||
           (!once && !points->armed.contains(name)) ||
           ((once || owner) && points->armed.contains(release));
  };
  registry.lock.Await(absl::Condition(&released));
  if (registry.Find(owner) != points.get()) {
    return;
  }
  if (once || owner) {
    points->armed.erase(release);
    points->waiting.erase(name);
    if (owner) {
      points->armed.erase(parked);
      if (!once) {
        points->armed.erase(name);
      }
    }
    registry.DropEmpty(owner);
  }
}

void FaultPoints::WaitWhileArmed(std::string_view name) {
  WaitForRelease(name, false);
}

void FaultPoints::ParkOnce(std::string_view name) {
  WaitForRelease(name, true);
}

}  // namespace duckdb

#endif
