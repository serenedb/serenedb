////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2014-2023 ArangoDB GmbH, Cologne, Germany
/// Copyright 2004-2014 triAGENS GmbH, Cologne, Germany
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
/// Copyright holder is ArangoDB GmbH, Cologne, Germany
////////////////////////////////////////////////////////////////////////////////

#include "server/storage/maintenance/loop.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/thread_annotations.h>
#include <absl/cleanup/cleanup.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <exception>
#include <memory>
#include <span>
#include <utility>
#include <vector>
#include <yaclib/async/contract.hpp>
#include <yaclib/async/promise.hpp>
#include <yaclib/async/when_any.hpp>
#include <yaclib/coro/await.hpp>
#include <yaclib/coro/future.hpp>
#include <yaclib/coro/on.hpp>
#include <yaclib/util/result.hpp>

#include "iresearch/index/compaction_policy.hpp"
#include "iresearch/index/merge/admission.hpp"
#include "iresearch/io/files/disk_turns.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/utils/debug/fault_points.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/log/log.hpp"
#include "server/app/async_runtime.hpp"
#include "server/app/lifecycle.hpp"
#include "server/app/metrics.hpp"
#include "server/catalog/transactions.hpp"
#include "server/storage/engine.hpp"

namespace sdb::search {
namespace {

using Clock = std::chrono::steady_clock;

constexpr Clock::duration kPoll = duckdb::DiskTurns::kTurn;
// Upper bound for the empty-compaction backoff: don't hammer compaction while
// the index is idle, but resume promptly once work appears.
constexpr Clock::duration kMaxCompactionBackoff = std::chrono::seconds{30};
constexpr double kBusySingletonRemovals = 0.2;
constexpr double kIdleSingletonRemovals = 0.1;
constexpr double kIdleSingletonDeletes = 0.;
constexpr double kLargestShare = 0.5;
constexpr uint32_t kQuietClaims = 5;
constexpr size_t kLargeMachineThreads = 12;
constexpr double kSmallMachineLargeSegmentShare = 0.25;

Clock::duration ToDuration(size_t msec) noexcept {
  return std::chrono::milliseconds{msec};
}

bool ShouldStop() noexcept {
  return lifecycle::IsStopping() || GetSearchEngine().IsStopping();
}

// Background compaction policy (the TieredMergePolicy analog), built per
// target from its WITH-configured settings.
irs::CompactionPolicy MakeTierPolicy(const TasksSettings& settings,
                                     uint32_t quiet_claims) {
  irs::index_utils::CompactionTier unbounded;
  unbounded.max_segments =
    settings.compaction_max_segments.load(std::memory_order_relaxed);
  unbounded.max_segments_bytes =
    settings.compaction_max_segments_bytes.load(std::memory_order_relaxed);
  unbounded.floor_segment_bytes =
    settings.compaction_floor_segment_bytes.load(std::memory_order_relaxed);
  if (BuildWorkers().scheduler.NumberOfThreads() < kLargeMachineThreads) {
    unbounded.large_segment_share = kSmallMachineLargeSegmentShare;
  }
  auto bounded = unbounded;
  bounded.min_singleton_removals =
    quiet_claims == 0 ? kBusySingletonRemovals : kIdleSingletonRemovals;
  if (quiet_claims != 0) {
    bounded.min_singleton_deletes = kIdleSingletonDeletes;
  }
  bounded.max_largest_share = kLargestShare;
  if (quiet_claims < kQuietClaims) {
    return irs::index_utils::MakePolicy(bounded);
  }
  return
    [bounded = irs::index_utils::MakePolicy(bounded),
     unbounded = irs::index_utils::MakePolicy(unbounded)](
      irs::Compaction& candidates, std::span<const irs::SegmentView> segments,
      const irs::CompactingSegments& compacting) {
      bounded(candidates, segments, compacting);
      if (candidates.empty()) {
        unbounded(candidates, segments, compacting);
      }
    };
}

enum class TargetState : uint8_t {
  Idle,
  Cascade,
  Merging,
  Settling,
};

struct Target {
  std::weak_ptr<Store> store;
  uint64_t serial = 0;
  size_t compaction_interval = 0;
  Clock::time_point compaction_at;
  Clock::time_point held_since = Clock::time_point::max();
  Clock::duration backoff{};
  uint64_t generation = 0;
  Tick last_write = 0;
  uint32_t quiet_claims = 0;
  TargetState state = TargetState::Idle;
};

struct Due {
  std::shared_ptr<Target> target;
  std::shared_ptr<Store> store;
  Clock::time_point held_since;
};

struct Targets {
  absl::Mutex mutex;
  std::vector<std::shared_ptr<Target>> all ABSL_GUARDED_BY(mutex);
  std::atomic<size_t> count{0};
  std::atomic<bool> settle_log{false};
  absl::Mutex wake_mutex;
  yaclib::Promise<> wake ABSL_GUARDED_BY(wake_mutex);
};

Targets& GetTargets() {
  static Targets targets;
  return targets;
}

void NoteWrite(Target& target, const Store& store, Clock::time_point now) {
  const auto write = store.LastWrite();
  if (write == target.last_write) {
    return;
  }
  target.last_write = write;
  target.quiet_claims = 0;
  target.backoff = {};
  target.compaction_at = std::min(target.compaction_at,
                                  now + ToDuration(target.compaction_interval));
}

void BackOff(Target& target) {
  const auto every = ToDuration(target.compaction_interval);
  target.backoff =
    std::min(kMaxCompactionBackoff,
             target.backoff == Clock::duration{} ? every : target.backoff * 2);
  target.compaction_at = Clock::now() + every + target.backoff;
}

void Merged(const std::weak_ptr<Target>& weak, catalog::Oid id,
            const MergeOutcome& outcome) {
  if (outcome.status.ok()) {
    SDB_TRACE(SEARCH, "successful compaction of Search index '", id,
              "', took: ", outcome.time_ms, "ms");
  } else {
    SDB_WARN(SEARCH, "error after running for ", outcome.time_ms,
             "ms while compacting Search index '", id,
             "': ", outcome.status.message());
  }
  const auto target = weak.lock();
  if (!target) {
    return;
  }
  {
    absl::MutexLock lock{&GetTargets().mutex};
    if (outcome.merged) {
      target->state = TargetState::Cascade;
      target->backoff = {};
      target->compaction_at =
        Clock::now() + ToDuration(target->compaction_interval);
    } else {
      target->state = TargetState::Idle;
      BackOff(*target);
    }
  }
  if (outcome.merged) {
    WakeMaintenance();
  }
}

void Settled(const std::weak_ptr<Target>& weak, bool settled, bool failed) {
  if (settled) {
    GetTargets().settle_log.store(true, std::memory_order_release);
  }
  if (const auto target = weak.lock()) {
    absl::MutexLock lock{&GetTargets().mutex};
    target->state = TargetState::Idle;
    if (failed) {
      BackOff(*target);
    }
  }
  WakeMaintenance();
}

void StartSettle(const std::shared_ptr<Target>& target,
                 const std::shared_ptr<Store>& store) {
  auto& engine = GetSearchEngine();
  [[maybe_unused]] const bool entered = engine.EnterMerge();
  SDB_ASSERT(entered);
  absl::Cleanup leave = [] { GetSearchEngine().LeaveMerge(); };
  auto lease = std::make_unique<MergeContexts::Lease>(
    engine.Merges(), engine.BackgroundMerges());
  {
    absl::MutexLock lock{&GetTargets().mutex};
    target->state = TargetState::Settling;
    target->compaction_at =
      Clock::now() + ToDuration(target->compaction_interval);
  }
  irs::AsyncRuntime::Get()
    .Run([target = std::weak_ptr{target}, store = std::weak_ptr{store},
          leave = std::move(leave), lease = std::move(lease)] mutable {
      bool settled = false;
      bool failed = false;
      if (const auto live = store.lock()) {
        try {
          settled = live->TrySettle(*lease);
        } catch (const std::exception& e) {
          failed = true;
          SDB_WARN(SEARCH, "error while settling Search index '", live->GetId(),
                   "': ", duckdb::ErrorData{e}.RawMessage());
        }
      }
      lease.reset();
      Settled(target, settled, failed);
    })
    .Detach();
}

void ClaimMerge(const std::shared_ptr<Target>& target,
                const std::shared_ptr<Store>& store) {
  SDB_IF_FAILURE("slow_search_task") { absl::SleepFor(absl::Seconds(5)); }
  SDB_WAIT_ON_FAILURE("pause_compaction_run");
  const auto& settings = store->GetTasksSettings();
  if (settings.compaction_interval_msec.load(std::memory_order_relaxed) == 0) {
    return;
  }
  uint32_t quiet_claims = 0;
  {
    absl::MutexLock lock{&GetTargets().mutex};
    NoteWrite(*target, *store, Clock::now());
    quiet_claims = target->quiet_claims;
  }
  if (quiet_claims != 0 && store->Unsettled()) {
    StartSettle(target, store);
    return;
  }
  SDB_IF_FAILURE("SearchCompactionTask::compactUnsafe") {
    THROW_SQL_ERROR(ERR_MSG("intentional debug error"));
  }
  auto& engine = GetSearchEngine();
  const auto workers = engine.BackgroundMerges();
  auto merge = store->Claim(
    MergeOrigin::Background, MakeTierPolicy(settings, quiet_claims),
    [] { return true; }, engine.BackgroundWorkers(workers.threads));
  {
    absl::MutexLock lock{&GetTargets().mutex};
    if (merge->Empty()) {
      target->quiet_claims = std::min(target->quiet_claims + 1, kQuietClaims);
    } else {
      target->state = TargetState::Merging;
    }
  }
  Store::Merge::Submit(
    std::move(merge), workers,
    [weak = std::weak_ptr{target}, id = store->GetId()](
      const MergeOutcome& outcome) { Merged(weak, id, outcome); });
}

struct Released {
  Tick tick = 0;
  std::weak_ptr<Store> store;
};

struct ReleasedQueue {
  absl::Mutex mutex;
  std::deque<Released> pending ABSL_GUARDED_BY(mutex);
  std::atomic<Tick> next{kAllApplied};
};

ReleasedQueue& GetReleased() {
  static ReleasedQueue queue;
  return queue;
}

}  // namespace

void DoCleanup(Store& idx) {
  metrics::Scoped guard{metrics::Gauge::CleanupActive};
  auto [res, time_ms] = idx.CleanupUnsafe();
  if (res.ok()) {
    SDB_TRACE(SEARCH, "successful cleanup of Search index '", idx.GetId(),
              "', took: ", time_ms, "ms");
  } else {
    SDB_WARN(SEARCH, "error after running for ", time_ms,
             "ms while cleaning up Search index '", idx.GetId(),
             "': ", res.message());
  }
}

void AddMaintenanceTarget(const std::shared_ptr<Store>& store) {
  auto target = std::make_shared<Target>();
  const auto& settings = store->GetTasksSettings();
  const auto now = Clock::now();
  target->store = store;
  target->serial = store->Serial();
  target->compaction_interval =
    settings.compaction_interval_msec.load(std::memory_order_relaxed);
  target->compaction_at = now + ToDuration(target->compaction_interval);
  target->generation = store->CompactionGeneration();
  target->last_write = store->LastWrite();
  auto& targets = GetTargets();
  absl::MutexLock lock{&targets.mutex};
  targets.all.push_back(std::move(target));
  targets.count.store(targets.all.size(), std::memory_order_release);
}

std::vector<WaitingMerge> WaitingMerges() {
  const auto now = Clock::now();
  const auto wall = duckdb::Timestamp::GetCurrentTimestamp();
  std::vector<WaitingMerge> waiting;
  auto& targets = GetTargets();
  absl::MutexLock lock{&targets.mutex};
  for (const auto& target : targets.all) {
    if (target->held_since == Clock::time_point::max()) {
      continue;
    }
    SDB_ASSERT(target->compaction_interval != 0);
    const auto waited = std::chrono::duration_cast<std::chrono::microseconds>(
      now - target->held_since);
    waiting.push_back({
      .store = target->serial,
      .since = duckdb::timestamp_tz_t{wall.value - waited.count()},
    });
  }
  return waiting;
}

void WakeMaintenance() noexcept {
  auto& targets = GetTargets();
  yaclib::Promise<> wake;
  {
    absl::MutexLock lock{&targets.wake_mutex};
    wake = std::move(targets.wake);
  }
  if (wake.Valid()) {
    std::move(wake).Set();
  }
}

bool HasMaintenanceWork(const Targets& targets) noexcept {
  return targets.count.load(std::memory_order_acquire) != 0 ||
         targets.settle_log.load(std::memory_order_acquire);
}

Clock::time_point RunMaintenanceTurn(Targets& targets, Tick& settled_commit) {
  const auto now = Clock::now();
  auto next = Clock::time_point::max();
  std::vector<Due> due;
  bool settle_log = false;
  {
    absl::MutexLock lock{&targets.mutex};
    std::erase_if(targets.all,
                  [](const auto& target) { return target->store.expired(); });
    targets.count.store(targets.all.size(), std::memory_order_release);
    settle_log = targets.settle_log.load(std::memory_order_acquire) &&
                 absl::c_none_of(targets.all, [](const auto& target) {
                   const auto store = target->store.lock();
                   return store && store->Unsettled();
                 });
    for (const auto& target : targets.all) {
      const auto store = target->store.lock();
      if (!store) {
        continue;
      }
      const auto& settings = store->GetTasksSettings();
      const size_t compaction_interval =
        settings.compaction_interval_msec.load(std::memory_order_relaxed);
      if (compaction_interval != target->compaction_interval) {
        target->compaction_interval = compaction_interval;
        target->backoff = {};
        target->held_since = Clock::time_point::max();
        if (target->state == TargetState::Cascade) {
          target->state = TargetState::Idle;
        }
        target->compaction_at = now + ToDuration(compaction_interval);
      }
      NoteWrite(*target, *store, now);
      if (compaction_interval == 0 || target->state == TargetState::Merging ||
          target->state == TargetState::Settling) {
        continue;
      }
      const auto generation = store->CompactionGeneration();
      if (target->state == TargetState::Cascade ||
          generation != target->generation || now >= target->compaction_at) {
        target->generation = generation;
        target->state = TargetState::Idle;
        due.push_back({
          .target = target,
          .store = store,
          .held_since = target->held_since,
        });
      } else {
        next = std::min(next, target->compaction_at);
      }
    }
  }
  const auto merges_max = GetSearchEngine().CompactionMaxMerges();
  if (merges_max != 0) {
    absl::c_stable_sort(due, [](const Due& lhs, const Due& rhs) {
      return lhs.held_since < rhs.held_since;
    });
  }
  size_t held = 0;
  for (size_t i = 0; i != due.size(); ++i) {
    if (ShouldStop()) {
      break;
    }
    if (merges_max != 0 && metrics::Get(metrics::Gauge::CompactionActive) >=
                             static_cast<int64_t>(merges_max)) {
      SDB_PARK_ONCE_ON_FAILURE("pause_compaction_held_back");
      const auto waiting = std::span{due}.subspan(i);
      held = waiting.size();
      absl::MutexLock lock{&targets.mutex};
      for (const auto& waits : waiting) {
        waits.target->state = TargetState::Cascade;
        waits.target->held_since = std::min(waits.target->held_since, now);
      }
      break;
    }
    const auto& [target, store, held_since] = due[i];
    if (held_since != Clock::time_point::max()) {
      absl::MutexLock lock{&targets.mutex};
      target->held_since = Clock::time_point::max();
    }
    try {
      ClaimMerge(target, store);
    } catch (const std::exception& e) {
      SDB_WARN(SEARCH,
               "could not start background compaction of Search index '",
               store->GetId(), "': ", duckdb::ErrorData{e}.RawMessage());
      absl::MutexLock lock{&targets.mutex};
      target->state = TargetState::Idle;
      BackOff(*target);
    }
  }
  metrics::Set(metrics::Gauge::CompactionPending, static_cast<int64_t>(held));
  if (settle_log) {
    const auto commit = catalog::Transactions::Get().LastCommit();
    if (commit == settled_commit) {
      targets.settle_log.store(false, std::memory_order_release);
      catalog::Transactions::Get().SettleLog();
    }
    settled_commit = commit;
  }
  return next;
}

yaclib::Future<> MaintenanceLoop() {
  auto& runtime = irs::AsyncRuntime::Get();
  auto& targets = GetTargets();
  Tick settled_commit = 0;
  auto turn_begin = Clock::now();
  try {
    while (!ShouldStop()) {
      auto [woken, wake] = yaclib::MakeContract<>();
      {
        absl::MutexLock lock{&targets.wake_mutex};
        targets.wake = std::move(wake);
      }
      auto next = Clock::time_point::max();
      if (HasMaintenanceWork(targets)) {
        co_await yaclib::On(runtime.Background());
        if (const auto now = Clock::now(); now >= turn_begin + kPoll) {
          duckdb::DiskTurns::Next(now - std::exchange(turn_begin, now));
          irs::MergeAdmission::WakeParked();
        }
        next = RunMaintenanceTurn(targets, settled_commit);
      } else {
        metrics::Set(metrics::Gauge::CompactionPending, 0);
      }
      co_await yaclib::WhenAny(
        runtime.Delay(std::clamp<Clock::duration>(
          next - Clock::now(), std::chrono::milliseconds{1}, kPoll)),
        std::move(woken));
    }
  } catch (const yaclib::StopException&) {
    SDB_TRACE(SEARCH, "maintenance loop stopped");
  } catch (const std::exception& ex) {
    SDB_ERROR(SEARCH, "maintenance loop terminated by exception: ",
              duckdb::ErrorData{ex}.RawMessage());
  }
  {
    absl::MutexLock lock{&targets.wake_mutex};
    targets.wake = {};
  }
  co_return {};
}

void QueueReleaseCleanup(const std::shared_ptr<Store>& store, Tick released) {
  auto& queue = GetReleased();
  absl::MutexLock lock{&queue.mutex};
  const auto at = absl::c_upper_bound(
    queue.pending, released,
    [](Tick tick, const Released& pending) { return tick < pending.tick; });
  queue.pending.insert(at, {.tick = released, .store = store});
  queue.next.store(queue.pending.front().tick, std::memory_order_release);
  metrics::Set(metrics::Gauge::CleanupPending,
               static_cast<int64_t>(queue.pending.size()));
  catalog::Transactions::Get().GarbageQueued(released);
}

bool ReleasedPending() noexcept {
  return GetReleased().next.load(std::memory_order_acquire) != kAllApplied;
}

std::vector<std::shared_ptr<Store>> LiveStores() {
  std::vector<std::shared_ptr<Store>> stores;
  auto& targets = GetTargets();
  absl::MutexLock lock{&targets.mutex};
  stores.reserve(targets.all.size());
  for (const auto& target : targets.all) {
    if (auto store = target->store.lock()) {
      stores.push_back(std::move(store));
    }
  }
  return stores;
}

void PruneVersions(std::span<const Tick> running, Tick published,
                   std::span<const StoreSnapshots> stores) {
  if (!VersionChain<StoreVersion>::AnyGarbage()) {
    return;
  }
  for (const auto& store : LiveStores()) {
    const auto* own = FindSnapshots(stores, store->GetId());
    store->PruneVersions(own ? std::span<const Tick>{own->running} : running,
                         published);
  }
}

void CloseStores() {
  for (const auto& store : LiveStores()) {
    store->Close();
  }
}

bool FreeVersions() {
  if (!VersionChain<StoreVersion>::AnyGarbage()) {
    return false;
  }
  VersionChain<StoreVersion>::SetAnyGarbage(false);
  bool remaining = false;
  bool has_older = false;
  for (const auto& store : LiveStores()) {
    remaining |= store->FreeVersions();
    has_older |= store->Versions().HasOlder();
  }
  if (remaining || has_older) {
    VersionChain<StoreVersion>::SetAnyGarbage(true);
  }
  return remaining;
}

void CleanupReleased(Tick oldest, std::span<const StoreSnapshots> stores) {
  auto latest = oldest;
  for (const auto& own : stores) {
    latest = std::max(latest, own.oldest);
  }
  auto& queue = GetReleased();
  if (latest < queue.next.load(std::memory_order_acquire)) {
    return;
  }
  std::vector<std::shared_ptr<Store>> due;
  {
    absl::MutexLock lock{&queue.mutex};
    for (auto it = queue.pending.begin();
         it != queue.pending.end() && it->tick <= latest;) {
      auto store = it->store.lock();
      const auto* own = store ? FindSnapshots(stores, store->GetId()) : nullptr;
      if (it->tick > (own ? std::max(oldest, own->oldest) : oldest)) {
        ++it;
        continue;
      }
      if (store && !absl::c_linear_search(due, store)) {
        due.push_back(std::move(store));
      }
      it = queue.pending.erase(it);
    }
    queue.next.store(
      queue.pending.empty() ? kAllApplied : queue.pending.front().tick,
      std::memory_order_release);
    metrics::Set(metrics::Gauge::CleanupPending,
                 static_cast<int64_t>(queue.pending.size()));
  }
  for (const auto& store : due) {
    store->RequestCleanup();
  }
}

}  // namespace sdb::search
