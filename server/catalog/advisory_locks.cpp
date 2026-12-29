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

#include "server/catalog/advisory_locks.hpp"

#include <absl/algorithm/container.h>
#include <absl/cleanup/cleanup.h>
#include <absl/strings/str_cat.h>
#include <absl/time/clock.h>

#include <algorithm>
#include <atomic>
#include <iterator>

#include "iresearch/utils/containers/sort_unique.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace sdb::catalog {
namespace {

bool Excludes(AdvisoryMode one, AdvisoryMode other) noexcept {
  return one == AdvisoryMode::Exclusive || other == AdvisoryMode::Exclusive;
}

}  // namespace

struct AdvisoryWaiter {
  AdvisoryHolder& holder;
  const AdvisoryRequest& request;
  const absl::Time since = absl::Now();
  std::atomic<bool> granted{false};
};

std::string_view NameOf(AdvisoryMode mode) noexcept {
  return mode == AdvisoryMode::Exclusive ? "ExclusiveLock" : "ShareLock";
}

AdvisoryLocks& AdvisoryLocks::Get() {
  static AdvisoryLocks gLocks;
  return gLocks;
}

AdvisoryHolder::~AdvisoryHolder() {
  if (!_held.empty()) {
    auto& locks = AdvisoryLocks::Get();
    locks.ReleaseAll(*this, AdvisoryUntil::TransactionEnd);
    locks.ReleaseAll(*this, AdvisoryUntil::Unlocked);
  }
}

void AdvisoryHolder::EndTransaction() noexcept {
  if (!_until_end.empty()) {
    AdvisoryLocks::Get().ReleaseAll(*this, AdvisoryUntil::TransactionEnd);
  }
}

bool AdvisoryLocks::IsHeldAgainst(const Lock& lock,
                                  const AdvisoryHolder& holder,
                                  AdvisoryMode mode) {
  return (lock.exclusive || mode == AdvisoryMode::Exclusive) &&
         absl::c_any_of(lock.holders, [&](const AdvisoryHolder* other) {
           return other != &holder;
         });
}

size_t AdvisoryLocks::PlaceFor(const Lock& lock, const AdvisoryHolder& holder,
                               const AdvisoryKey& key) {
  const auto held = holder._held.find(key);
  if (held == holder._held.end()) {
    return lock.waiting.size();
  }
  const auto own = held->second.Has(AdvisoryMode::Exclusive)
                     ? AdvisoryMode::Exclusive
                     : AdvisoryMode::Share;
  const auto blocked =
    absl::c_find_if(lock.waiting, [&](const AdvisoryWaiter* waiter) {
      return &waiter->holder != &holder && Excludes(own, waiter->request.mode);
    });
  return static_cast<size_t>(blocked - lock.waiting.begin());
}

bool AdvisoryLocks::MustWait(const Lock& lock, const AdvisoryHolder& holder,
                             AdvisoryMode mode, size_t place) {
  const auto ahead = lock.waiting.begin();
  return IsHeldAgainst(lock, holder, mode) ||
         std::any_of(ahead, ahead + static_cast<ptrdiff_t>(place),
                     [&](const AdvisoryWaiter* waiter) {
                       return &waiter->holder != &holder &&
                              Excludes(mode, waiter->request.mode);
                     });
}

void AdvisoryLocks::Grant(Lock& lock, AdvisoryHolder& holder,
                          const AdvisoryRequest& request) {
  lock.holders.insert(&holder);
  lock.exclusive |= request.mode == AdvisoryMode::Exclusive;
  auto& held = holder._held[request.key];
  if (request.until == AdvisoryUntil::TransactionEnd &&
      !held.Has(AdvisoryUntil::TransactionEnd)) {
    holder._until_end.push_back(request.key);
  }
  ++held.Count(request.mode, request.until);
}

AdvisoryLocks::Lock& AdvisoryLocks::LockOf(const AdvisoryWaiter& waiter) {
  const auto lock = _locks.find(waiter.request.key);
  SDB_ASSERT(lock != _locks.end());
  return lock->second;
}

void AdvisoryLocks::EndWait(AdvisoryWaiter& waiter) {
  auto& waits = waiter.holder._waits;
  std::erase(waits, &waiter);
  if (waits.empty()) {
    _waiting.erase(&waiter.holder);
  }
}

void AdvisoryLocks::LetGo(Lock& lock, AdvisoryWaiter& waiter) {
  Grant(lock, waiter.holder, waiter.request);
  EndWait(waiter);
  waiter.granted.store(true, std::memory_order_release);
}

bool AdvisoryLocks::LetGoFirst(Lock& lock) {
  auto& waiting = lock.waiting;
  auto next = waiting.begin();
  while (next != waiting.end() &&
         !IsHeldAgainst(lock, (*next)->holder, (*next)->request.mode)) {
    LetGo(lock, **next++);
  }
  const bool any = next != waiting.begin();
  waiting.erase(waiting.begin(), next);
  return any;
}

bool AdvisoryLocks::Settle(AdvisoryHolder& holder,
                           AdvisoryHolder::HeldLocks::iterator held) {
  if (held->second.Has(AdvisoryMode::Exclusive)) {
    return false;
  }
  const auto found = _locks.find(held->first);
  auto& lock = found->second;
  if (held->second.IsFree()) {
    holder._held.erase(held);
    lock.holders.erase(&holder);
  }
  lock.exclusive = false;
  const bool any = LetGoFirst(lock);
  if (lock.holders.empty()) {
    SDB_ASSERT(lock.waiting.empty());
    _locks.erase(found);
  }
  return any;
}

bool AdvisoryLocks::TryAcquire(AdvisoryHolder& holder,
                               const AdvisoryRequest& request) {
  absl::MutexLock guard{&_mutex};
  auto& lock = _locks[request.key];
  if (MustWait(lock, holder, request.mode,
               PlaceFor(lock, holder, request.key))) {
    return false;
  }
  Grant(lock, holder, request);
  return true;
}

void AdvisoryLocks::Acquire(duckdb::ClientContext& context,
                            AdvisoryHolder& holder,
                            const AdvisoryRequest& request,
                            absl::Duration limit) {
  AdvisoryWaiter waiter{.holder = holder, .request = request};
  {
    absl::MutexLock guard{&_mutex};
    auto& lock = _locks[request.key];
    const auto place = PlaceFor(lock, holder, request.key);
    if (!MustWait(lock, holder, request.mode, place)) {
      Grant(lock, holder, request);
      return;
    }
    lock.waiting.insert(lock.waiting.begin() + static_cast<ptrdiff_t>(place),
                        &waiter);
    holder._waits.push_back(&waiter);
    _waiting.insert(&holder);
  }
  absl::Cleanup give_up = [&] { GiveUp(waiter); };
  if (const auto cycle = BreakCycles(waiter); !cycle.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_T_R_DEADLOCK_DETECTED),
                    ERR_MSG("deadlock detected"), ERR_DETAIL(cycle));
  }
  absl::MutexLock wait{&duckdb::ClientContext::AwaitMutex()};
  if (!context.AwaitFor(
        [&] { return waiter.granted.load(std::memory_order_acquire); },
        limit)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_LOCK_NOT_AVAILABLE),
                    ERR_MSG("canceling statement due to lock timeout"));
  }
  std::move(give_up).Cancel();
}

void AdvisoryLocks::GiveUp(AdvisoryWaiter& waiter) noexcept {
  bool any = false;
  {
    absl::MutexLock guard{&_mutex};
    const auto& request = waiter.request;
    if (waiter.granted.load(std::memory_order_relaxed)) {
      const auto held = waiter.holder._held.find(request.key);
      --held->second.Count(request.mode, request.until);
      any = Settle(waiter.holder, held);
    } else {
      auto& lock = LockOf(waiter);
      std::erase(lock.waiting, &waiter);
      EndWait(waiter);
      any = LetGoFirst(lock);
    }
  }
  if (any) {
    duckdb::ClientContext::Notify();
  }
}

bool AdvisoryLocks::Release(AdvisoryHolder& holder, const AdvisoryKey& key,
                            AdvisoryMode mode) {
  bool any = false;
  {
    absl::MutexLock guard{&_mutex};
    const auto held = holder._held.find(key);
    if (held == holder._held.end()) {
      return false;
    }
    auto& count = held->second.Count(mode, AdvisoryUntil::Unlocked);
    if (count == 0) {
      return false;
    }
    --count;
    any = Settle(holder, held);
  }
  if (any) {
    duckdb::ClientContext::Notify();
  }
  return true;
}

void AdvisoryLocks::ReleaseAll(AdvisoryHolder& holder,
                               AdvisoryUntil until) noexcept {
  bool any = false;
  {
    absl::MutexLock guard{&_mutex};
    if (until == AdvisoryUntil::TransactionEnd) {
      for (const auto& key : holder._until_end) {
        if (const auto held = holder._held.find(key);
            held != holder._held.end()) {
          held->second.Clear(until);
          any |= Settle(holder, held);
        }
      }
      holder._until_end.clear();
    } else {
      for (auto next = holder._held.begin(); next != holder._held.end();) {
        const auto held = next++;
        held->second.Clear(until);
        any |= Settle(holder, held);
      }
    }
  }
  if (any) {
    duckdb::ClientContext::Notify();
  }
}

template<typename Visit>
void AdvisoryLocks::VisitBlockers(const AdvisoryWaiter& waiter,
                                  Visit&& visit) const {
  const auto& lock = _locks.find(waiter.request.key)->second;
  const auto goes_on = [&](const AdvisoryHolder& holder, AdvisoryMode mode) {
    return &holder == &waiter.holder || !Excludes(mode, waiter.request.mode) ||
           visit(holder, mode);
  };
  const auto self = absl::c_find(lock.waiting, &waiter);
  for (const auto* ahead : std::ranges::subrange{
         std::make_reverse_iterator(self), lock.waiting.rend()}) {
    if (!goes_on(ahead->holder, ahead->request.mode)) {
      return;
    }
  }
  for (const auto* holder : lock.holders) {
    if (!goes_on(*holder, lock.exclusive ? AdvisoryMode::Exclusive
                                         : AdvisoryMode::Share)) {
      return;
    }
  }
}

std::vector<AdvisoryWaiter*> AdvisoryLocks::FindCycle(
  AdvisoryWaiter& waiter) const {
  struct Step {
    AdvisoryWaiter* waiter;
    size_t from;
  };
  std::vector<Step> steps{{&waiter, 0}};
  irs::containers::FlatHashSet<const AdvisoryHolder*> seen;
  for (size_t at = 0; at < steps.size(); ++at) {
    bool closed = false;
    VisitBlockers(*steps[at].waiter,
                  [&](const AdvisoryHolder& blocker, AdvisoryMode mode) {
                    closed |= &blocker == &waiter.holder;
                    if (seen.insert(&blocker).second) {
                      for (auto* wait : blocker._waits) {
                        steps.push_back({wait, at});
                      }
                    }
                    return mode != AdvisoryMode::Exclusive;
                  });
    if (closed) {
      std::vector<AdvisoryWaiter*> cycle{steps[at].waiter};
      while (at != 0) {
        at = steps[at].from;
        cycle.push_back(steps[at].waiter);
      }
      absl::c_reverse(cycle);
      return cycle;
    }
  }
  return {};
}

std::string AdvisoryLocks::BreakCycles(AdvisoryWaiter& waiter) {
  bool any = false;
  absl::Cleanup wake = [&] {
    if (any) {
      duckdb::ClientContext::Notify();
    }
  };
  absl::MutexLock guard{&_mutex};
  while (!waiter.granted.load(std::memory_order_relaxed) &&
         !waiter.holder._held.empty()) {
    const auto cycle = FindCycle(waiter);
    if (cycle.empty()) {
      break;
    }
    AdvisoryWaiter* free = nullptr;
    for (auto* each : cycle) {
      if (!IsHeldAgainst(LockOf(*each), each->holder, each->request.mode)) {
        free = each;
        break;
      }
    }
    if (!free) {
      return Describe(cycle);
    }
    auto& lock = LockOf(*free);
    std::erase(lock.waiting, free);
    LetGo(lock, *free);
    any = true;
  }
  return {};
}

std::string AdvisoryLocks::Describe(std::span<AdvisoryWaiter* const> cycle) {
  std::string detail;
  for (size_t i = 0; i < cycle.size(); ++i) {
    const auto& waiter = *cycle[i];
    const auto& key = waiter.request.key;
    absl::StrAppend(&detail, i == 0 ? "" : "\n", "Process ",
                    waiter.holder._process, " waits for ",
                    NameOf(waiter.request.mode), " on advisory lock [",
                    key.database, ",", key.First(), ",", key.Second(), ",",
                    key.Kind(), "]; blocked by process ",
                    cycle[(i + 1) % cycle.size()]->holder._process, ".");
  }
  return detail;
}

std::vector<AdvisoryLockInfo> AdvisoryLocks::All() const {
  std::vector<AdvisoryLockInfo> locks;
  absl::MutexLock guard{&_mutex};
  for (const auto& [key, lock] : _locks) {
    for (const auto* holder : lock.holders) {
      const auto& held = holder->_held.find(key)->second;
      for (const auto mode : {AdvisoryMode::Share, AdvisoryMode::Exclusive}) {
        if (held.Has(mode)) {
          locks.push_back(
            {.key = key, .mode = mode, .process = holder->_process});
        }
      }
    }
    for (const auto* waiter : lock.waiting) {
      locks.push_back({.key = key,
                       .mode = waiter->request.mode,
                       .process = waiter->holder._process,
                       .waits_since = waiter->since});
    }
  }
  return locks;
}

std::vector<int32_t> AdvisoryLocks::Blocking(int32_t process) const {
  std::vector<int32_t> blocking;
  absl::MutexLock guard{&_mutex};
  for (const auto* holder : _waiting) {
    if (holder->_process != process) {
      continue;
    }
    for (const auto* waiter : holder->_waits) {
      VisitBlockers(*waiter, [&](const AdvisoryHolder& blocker, AdvisoryMode) {
        blocking.push_back(blocker._process);
        return true;
      });
    }
  }
  irs::containers::SortUnique(blocking);
  return blocking;
}

}  // namespace sdb::catalog
