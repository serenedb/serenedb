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

#include <array>
#include <atomic>
#include <cstdint>
#include <optional>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "server/catalog/definition.hpp"
#include "server/catalog/log/log.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"

namespace sdb::catalog {

struct CounterValue {
  bool operator==(const CounterValue&) const = default;

  int64_t last = 0;
  bool called = false;
};

struct SequenceRun {
  int64_t first = 0;
  uint64_t count = 0;
};

struct SequenceRuns {
  std::array<SequenceRun, 2> runs;
  uint32_t size = 0;
};

class Counter final : public Running {
 public:
  struct Taken {
    SequenceRun run;
    Lsn place = 0;
  };

  Counter(Oid oid, CounterValue value, bool committed) noexcept
    : _oid{oid}, _value{value}, _reserved{value}, _committed{committed} {}

  Oid GetOid() const noexcept { return _oid; }
  bool Committed() const noexcept {
    return _committed.load(std::memory_order_acquire);
  }
  CounterValue Value() const ABSL_LOCKS_EXCLUDED(_mutex);
  CounterValue Reserved() const ABSL_LOCKS_EXCLUDED(_mutex);

  Taken Take(const Object& sequence, uint64_t count)
    ABSL_LOCKS_EXCLUDED(_mutex);
  Lsn Set(const Object& sequence, CounterValue value)
    ABSL_LOCKS_EXCLUDED(_mutex);

  void Commit(Lsn place) noexcept ABSL_LOCKS_EXCLUDED(_mutex);
  std::optional<CounterValue> Settle() ABSL_LOCKS_EXCLUDED(_mutex);

  void Replacing() noexcept {
    _replacing.fetch_add(1, std::memory_order_seq_cst);
  }
  void NotReplaced() noexcept {
    _replacing.fetch_sub(1, std::memory_order_seq_cst);
  }
  uint32_t Replacements() const noexcept {
    return _replacing.load(std::memory_order_seq_cst);
  }

 private:
  struct Logged {
    RecordBuffer record;
    Log::Range range;
  };

  Log* LogOf(const Object& sequence) const noexcept;
  uint64_t Block(uint64_t cache) const ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);
  Logged Reserve(Log& log, CounterValue value)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  const Oid _oid;
  mutable absl::Mutex _mutex;
  CounterValue _value ABSL_GUARDED_BY(_mutex);
  CounterValue _reserved ABSL_GUARDED_BY(_mutex);
  uint64_t _used ABSL_GUARDED_BY(_mutex) = 0;
  uint64_t _left ABSL_GUARDED_BY(_mutex) = 0;
  Lsn _place ABSL_GUARDED_BY(_mutex) = 0;
  std::atomic<uint32_t> _replacing{0};
  std::atomic<bool> _committed;
};

class SequenceCache final {
 public:
  int64_t Next(duckdb::ClientContext& context, const Object& sequence)
    ABSL_LOCKS_EXCLUDED(_mutex);
  void Next(duckdb::ClientContext& context, const Object& sequence,
            uint64_t count, SequenceRuns& runs) ABSL_LOCKS_EXCLUDED(_mutex);
  int64_t Current(const Object& sequence) const ABSL_LOCKS_EXCLUDED(_mutex);
  int64_t Last(duckdb::ClientContext& context) const
    ABSL_LOCKS_EXCLUDED(_mutex);
  Oid LastUsed() const ABSL_LOCKS_EXCLUDED(_mutex) {
    absl::MutexLock lock{&_mutex};
    return _last_used;
  }
  void Set(duckdb::ClientContext& context, const Object& sequence,
           int64_t value, bool called) ABSL_LOCKS_EXCLUDED(_mutex);
  void Clear() ABSL_LOCKS_EXCLUDED(_mutex);

 private:
  struct Cached {
    Oid counter = 0;
    Counter::Taken taken;
    std::optional<int64_t> last;
  };

  Cached& CachedOf(const Object& sequence, const Counter& counter)
    ABSL_EXCLUSIVE_LOCKS_REQUIRED(_mutex);

  mutable absl::Mutex _mutex;
  irs::containers::FlatHashMap<Oid, Cached> _cached ABSL_GUARDED_BY(_mutex);
  Oid _last_used ABSL_GUARDED_BY(_mutex) = 0;
};

CounterValue StartOf(const SequenceDefinition& sequence) noexcept;
std::optional<int64_t> Successor(const SequenceDefinition& sequence,
                                 const CounterValue& value) noexcept;

}  // namespace sdb::catalog
