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

#include "catalog/sequence.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <bit>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string_view>
#include <utility>

#include "catalog/record.hpp"
#include "catalog/transaction.hpp"
#include "catalog/transactions.hpp"

namespace sdb::catalog {
namespace {

constexpr uint64_t kMinBlock = 32;
constexpr uint64_t kMaxBlock = 4'096;

std::optional<SequenceRun> TakeRun(const SequenceDefinition& sequence,
                                   CounterValue& value,
                                   uint64_t count) noexcept {
  SDB_ASSERT(count != 0);
  const auto first = Successor(sequence, value);
  if (!first) {
    return std::nullopt;
  }
  const auto from = static_cast<uint64_t>(*first);
  const auto increment = static_cast<uint64_t>(sequence.increment);
  const auto steps =
    sequence.increment > 0
      ? (static_cast<uint64_t>(sequence.max) - from) / increment
      : (from - static_cast<uint64_t>(sequence.min)) / (0 - increment);
  const auto more = std::min(count - 1, steps);
  value = {.last = static_cast<int64_t>(from + more * increment),
           .called = true};
  return SequenceRun{.first = *first, .count = more + 1};
}

uint64_t TakeAhead(const SequenceDefinition& sequence, CounterValue& value,
                   uint64_t count) noexcept {
  uint64_t taken = 0;
  while (taken < count) {
    const auto run = TakeRun(sequence, value, count - taken);
    if (!run) {
      break;
    }
    taken += run->count;
  }
  return taken;
}

[[noreturn]] void ThrowLimit(const Object& sequence) {
  const auto& definition = sequence.As<SequenceDefinition>();
  const bool up = definition.increment > 0;
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_SEQUENCE_GENERATOR_LIMIT_EXCEEDED),
                  ERR_MSG("nextval: reached ", up ? "maximum" : "minimum",
                          " value of sequence \"", sequence.header.name, "\" (",
                          up ? definition.max : definition.min, ")"));
}

const Object& NewestOf(duckdb::ClientContext& context, const Object& sequence) {
  const auto* newest = context.Transaction().Newest(sequence.header.oid);
  return newest ? *newest : sequence;
}

[[noreturn]] void ThrowNotDefined(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                  ERR_MSG(what, " is not yet defined in this session"));
}

}  // namespace

CounterValue StartOf(const SequenceDefinition& sequence) noexcept {
  return {.last = sequence.start};
}

std::optional<int64_t> Successor(const SequenceDefinition& sequence,
                                 const CounterValue& value) noexcept {
  auto next = value.last;
  if ((value.called &&
       __builtin_add_overflow(value.last, sequence.increment, &next)) ||
      next < sequence.min || next > sequence.max) {
    if (!sequence.cycle) {
      return std::nullopt;
    }
    return sequence.increment > 0 ? sequence.min : sequence.max;
  }
  return next;
}

CounterValue Counter::Value() const {
  absl::MutexLock lock{&_mutex};
  return _value;
}

CounterValue Counter::Reserved() const {
  absl::MutexLock lock{&_mutex};
  return _reserved;
}

Log* Counter::LogOf(const Object& sequence) const noexcept {
  return Committed() && !IsSession(sequence.header.oid)
           ? Transactions::Get().GetLog()
           : nullptr;
}

uint64_t Counter::Block(uint64_t cache) const {
  return std::max(std::bit_ceil(std::clamp(_used / 16, kMinBlock, kMaxBlock)),
                  cache);
}

Counter::Logged Counter::Reserve(Log& log, CounterValue value) {
  const CounterState state{.counter = _oid, .value = value};
  Logged logged{.record = CountersRecord({&state, 1})};
  logged.range = log.Reserve(logged.record.PayloadBytes());
  _reserved = value;
  _place = logged.range.end;
  return logged;
}

Counter::Taken Counter::Take(const Object& sequence, uint64_t count) {
  const auto& definition = sequence.As<SequenceDefinition>();
  auto* log = LogOf(sequence);
  const auto cache =
    Committed() ? std::max<uint64_t>(definition.cache, 1) : uint64_t{1};
  std::optional<Logged> logged;
  Taken taken;
  {
    absl::MutexLock lock{&_mutex};
    const auto run =
      TakeRun(definition, _value, (count + cache - 1) / cache * cache);
    if (!run) {
      ThrowLimit(sequence);
    }
    taken.run = *run;
    _used += run->count;
    if (log) {
      if (run->count <= _left) {
        _left -= run->count;
      } else {
        auto ahead = _value;
        _left = TakeAhead(definition, ahead, Block(cache));
        logged = Reserve(*log, ahead);
      }
      taken.place = _place;
    }
  }
  if (logged) {
    log->Write(logged->range, logged->record);
  }
  return taken;
}

Lsn Counter::Set(const Object& sequence, CounterValue value) {
  const auto& definition = sequence.As<SequenceDefinition>();
  if (value.last < definition.min || value.last > definition.max) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("setval: value ", value.last, " is out of bounds for sequence \"",
              sequence.header.name, "\" (", definition.min, "..",
              definition.max, ")"));
  }
  auto* log = LogOf(sequence);
  std::optional<Logged> logged;
  {
    absl::MutexLock lock{&_mutex};
    _value = value;
    _left = 0;
    if (log) {
      logged = Reserve(*log, value);
    }
  }
  if (!logged) {
    return 0;
  }
  log->Write(logged->range, logged->record);
  return logged->range.end;
}

void Counter::Commit(Lsn place) noexcept {
  absl::MutexLock lock{&_mutex};
  _reserved = _value;
  _left = 0;
  _place = place;
  _committed.store(true, std::memory_order_release);
}

std::optional<CounterValue> Counter::Settle() {
  absl::MutexLock lock{&_mutex};
  if (_reserved == _value) {
    return std::nullopt;
  }
  _reserved = _value;
  _left = 0;
  return _value;
}

SequenceCache::Cached& SequenceCache::CachedOf(const Object& sequence,
                                               const Counter& counter) {
  auto& cached = _cached[sequence.header.oid];
  if (cached.counter != counter.GetOid()) {
    cached.counter = counter.GetOid();
    cached.taken = {};
  }
  return cached;
}

int64_t SequenceCache::Next(duckdb::ClientContext& context,
                            const Object& sequence) {
  SequenceRuns runs;
  Next(context, sequence, 1, runs);
  return runs.runs.front().first;
}

void SequenceCache::Next(duckdb::ClientContext& context, const Object& seen,
                         uint64_t count, SequenceRuns& runs) {
  const auto& sequence = NewestOf(context, seen);
  const auto increment =
    static_cast<uint64_t>(sequence.As<SequenceDefinition>().increment);
  const auto after = [&](const SequenceRun& run, uint64_t steps) {
    return static_cast<int64_t>(static_cast<uint64_t>(run.first) +
                                steps * increment);
  };
  auto& counter = sequence.RunningAs<Counter>();
  absl::MutexLock lock{&_mutex};
  auto& cached = CachedOf(sequence, counter);
  auto& run = cached.taken.run;
  runs.size = 0;
  for (uint64_t produced = 0; produced < count;) {
    if (run.count == 0) {
      cached.taken = counter.Take(sequence, count - produced);
    }
    const auto take = std::min(run.count, count - produced);
    SDB_ENSURE(runs.size != runs.runs.size(), "sequence ", sequence.header.oid,
               " gave a batch in more than two runs");
    runs.runs[runs.size++] = {.first = run.first, .count = take};
    produced += take;
    cached.last = after(run, take - 1);
    run = {.first = after(run, take), .count = run.count - take};
  }
  _last_used = sequence.header.oid;
  context.Transaction().Took(sequence, cached.taken.place);
}

int64_t SequenceCache::Current(const Object& sequence) const {
  absl::MutexLock lock{&_mutex};
  const auto it = _cached.find(sequence.header.oid);
  if (it == _cached.end() || !it->second.last) {
    ThrowNotDefined(
      absl::StrCat("currval of sequence \"", sequence.header.name, "\""));
  }
  return *it->second.last;
}

int64_t SequenceCache::Last(duckdb::ClientContext& context) const {
  absl::MutexLock lock{&_mutex};
  const auto it = _cached.find(_last_used);
  if (it == _cached.end() || !it->second.last ||
      !context.View().Find(_last_used)) {
    ThrowNotDefined("lastval");
  }
  return *it->second.last;
}

void SequenceCache::Set(duckdb::ClientContext& context, const Object& seen,
                        int64_t value, bool called) {
  const auto& sequence = NewestOf(context, seen);
  auto& counter = sequence.RunningAs<Counter>();
  absl::MutexLock lock{&_mutex};
  context.Transaction().Took(
    sequence, counter.Set(sequence, {.last = value, .called = called}));
  auto& cached = CachedOf(sequence, counter);
  cached.taken = {};
  if (called) {
    cached.last = value;
  }
}

void SequenceCache::Clear() {
  absl::MutexLock lock{&_mutex};
  _cached.clear();
  _last_used = 0;
}

}  // namespace sdb::catalog
