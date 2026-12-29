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

#include <absl/base/thread_annotations.h>
#include <absl/synchronization/mutex.h>
#include <absl/time/time.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::catalog {

struct AdvisoryKey {
  Oid database = 0;
  uint64_t number = 0;
  bool of_two = false;

  uint32_t First() const noexcept { return number >> 32; }
  uint32_t Second() const noexcept { return static_cast<uint32_t>(number); }
  int16_t Kind() const noexcept { return of_two ? 2 : 1; }

  friend bool operator==(const AdvisoryKey&, const AdvisoryKey&) = default;

  template<typename H>
  friend H AbslHashValue(H hash, const AdvisoryKey& key) {
    return H::combine(std::move(hash), key.database, key.number, key.of_two);
  }
};

enum class AdvisoryMode : uint8_t {
  Share,
  Exclusive,
};

enum class AdvisoryUntil : uint8_t {
  Unlocked,
  TransactionEnd,
};

struct AdvisoryRequest {
  AdvisoryKey key;
  AdvisoryMode mode = AdvisoryMode::Exclusive;
  AdvisoryUntil until = AdvisoryUntil::Unlocked;
};

struct AdvisoryLockInfo {
  AdvisoryKey key;
  AdvisoryMode mode = AdvisoryMode::Exclusive;
  int32_t process = 0;
  std::optional<absl::Time> waits_since;
};

std::string_view NameOf(AdvisoryMode mode) noexcept;

struct AdvisoryWaiter;

class AdvisoryHolder final {
 public:
  explicit AdvisoryHolder(int32_t process) noexcept : _process{process} {}
  ~AdvisoryHolder();

  AdvisoryHolder(const AdvisoryHolder&) = delete;
  AdvisoryHolder& operator=(const AdvisoryHolder&) = delete;

  void EndTransaction() noexcept;

 private:
  friend class AdvisoryLocks;

  struct Held {
    std::array<std::array<uint32_t, 2>, 2> counts{};

    uint32_t& Count(AdvisoryMode mode, AdvisoryUntil until) noexcept {
      return counts[std::to_underlying(mode)][std::to_underlying(until)];
    }
    bool Has(AdvisoryMode mode) const noexcept {
      const auto& of_mode = counts[std::to_underlying(mode)];
      return of_mode[0] != 0 || of_mode[1] != 0;
    }
    bool Has(AdvisoryUntil until) const noexcept {
      const auto i = std::to_underlying(until);
      return counts[0][i] != 0 || counts[1][i] != 0;
    }
    void Clear(AdvisoryUntil until) noexcept {
      Count(AdvisoryMode::Share, until) = 0;
      Count(AdvisoryMode::Exclusive, until) = 0;
    }
    bool IsFree() const noexcept {
      return !Has(AdvisoryMode::Share) && !Has(AdvisoryMode::Exclusive);
    }
  };

  using HeldLocks = irs::containers::FlatHashMap<AdvisoryKey, Held>;

  const int32_t _process;
  HeldLocks _held;
  std::vector<AdvisoryKey> _until_end;
  std::vector<AdvisoryWaiter*> _waits;
};

class AdvisoryLocks final {
 public:
  static AdvisoryLocks& Get();

  void Acquire(duckdb::ClientContext& context, AdvisoryHolder& holder,
               const AdvisoryRequest& request, absl::Duration limit)
    ABSL_LOCKS_EXCLUDED(_mutex);
  bool TryAcquire(AdvisoryHolder& holder, const AdvisoryRequest& request)
    ABSL_LOCKS_EXCLUDED(_mutex);
  bool Release(AdvisoryHolder& holder, const AdvisoryKey& key,
               AdvisoryMode mode) ABSL_LOCKS_EXCLUDED(_mutex);
  void ReleaseAll(AdvisoryHolder& holder, AdvisoryUntil until) noexcept
    ABSL_LOCKS_EXCLUDED(_mutex);

  std::vector<AdvisoryLockInfo> All() const ABSL_LOCKS_EXCLUDED(_mutex);
  std::vector<int32_t> Blocking(int32_t process) const
    ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  struct Lock {
    irs::containers::FlatHashSet<AdvisoryHolder*> holders;
    std::vector<AdvisoryWaiter*> waiting;
    bool exclusive = false;
  };

  static bool IsHeldAgainst(const Lock& lock, const AdvisoryHolder& holder,
                            AdvisoryMode mode);
  static size_t PlaceFor(const Lock& lock, const AdvisoryHolder& holder,
                         const AdvisoryKey& key);
  static bool MustWait(const Lock& lock, const AdvisoryHolder& holder,
                       AdvisoryMode mode, size_t place);
  static void Grant(Lock& lock, AdvisoryHolder& holder,
                    const AdvisoryRequest& request);

  Lock& LockOf(const AdvisoryWaiter& waiter)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void EndWait(AdvisoryWaiter& waiter) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void LetGo(Lock& lock, AdvisoryWaiter& waiter)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool LetGoFirst(Lock& lock) ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  bool Settle(AdvisoryHolder& holder, AdvisoryHolder::HeldLocks::iterator held)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  void GiveUp(AdvisoryWaiter& waiter) noexcept ABSL_LOCKS_EXCLUDED(_mutex);

  template<typename Visit>
  void VisitBlockers(const AdvisoryWaiter& waiter, Visit&& visit) const
    ABSL_SHARED_LOCKS_REQUIRED(_mutex);
  std::vector<AdvisoryWaiter*> FindCycle(AdvisoryWaiter& waiter) const
    ABSL_SHARED_LOCKS_REQUIRED(_mutex);
  std::string BreakCycles(AdvisoryWaiter& waiter) ABSL_LOCKS_EXCLUDED(_mutex);
  static std::string Describe(std::span<AdvisoryWaiter* const> cycle);

  mutable absl::Mutex _mutex;
  irs::containers::FlatHashMap<AdvisoryKey, Lock> _locks
    ABSL_GUARDED_BY(_mutex);
  irs::containers::FlatHashSet<const AdvisoryHolder*> _waiting
    ABSL_GUARDED_BY(_mutex);
};

}  // namespace sdb::catalog
