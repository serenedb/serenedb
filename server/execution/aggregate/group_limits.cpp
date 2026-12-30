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

#include "server/execution/aggregate/group_limits.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <functional>
#include <memory>
#include <mutex>
#include <numeric>
#include <utility>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/system/cpu_groups.hpp"
#include "iresearch/vector/flat.hpp"
#include "server/execution/collection/radix_partitioning.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/result_modifier.hpp"

namespace irs {
namespace {

using duckdb::FlatVector;

constexpr size_t kSharedStep = 64;
constexpr size_t kBatchesPerLimit = 8;
constexpr size_t kLeastCountedRows = 32;
constexpr size_t kLeastCountedWords = 64;
constexpr size_t kSampledGroups = 256;

std::vector<duckdb::BoundOrderByNode> OrdersByColumn(
  std::span<const duckdb::LogicalType> types,
  std::span<const duckdb::OrderModifiers> modifiers) {
  std::vector<duckdb::BoundOrderByNode> orders;
  orders.reserve(types.size());
  for (size_t i = 0; i < types.size(); ++i) {
    orders.emplace_back(
      modifiers[i].order_type, modifiers[i].null_type,
      std::make_unique<duckdb::BoundReferenceExpression>(types[i], i));
  }
  return orders;
}

std::vector<duckdb::column_t> BoundColumns(const duckdb::GroupLimit& limit,
                                           size_t group_count) {
  if (limit.by_hash) {
    return {group_count};
  }
  if (!limit.RanksByAggregate(group_count)) {
    return limit.KeyColumns(group_count);
  }
  const auto end = absl::c_find_if(
    limit.columns, [&](duckdb::idx_t column) { return column >= group_count; });
  return {limit.columns.begin(), end};
}

KeyedRows KeysOf(std::span<const duckdb::LogicalType> group_types,
                 std::span<const duckdb::column_t> columns,
                 const std::vector<duckdb::OrderModifiers>& modifiers,
                 std::span<const duckdb::LogicalType> beside) {
  std::vector<duckdb::LogicalType> types;
  types.reserve(columns.size() + beside.size());
  for (const auto column : columns) {
    types.push_back(column < group_types.size() ? group_types[column]
                                                : duckdb::LogicalType::HASH);
  }
  const auto orders = OrdersByColumn(types, modifiers);
  std::vector<duckdb::idx_t> output(beside.size());
  absl::c_iota(output, columns.size());
  types.insert(types.end(), beside.begin(), beside.end());
  return {orders, types, output, KeyedRows::Texts::Whole};
}

void GatherKeys(const GroupBound& bound,
                const duckdb::TupleDataCollection& groups, duckdb::Vector& rows,
                size_t count, duckdb::DataChunk& keys) {
  const auto& all = *FlatVector::IncrementalSelectionVector();
  keys.Reset();
  for (size_t i = 0; i < bound.columns.size(); ++i) {
    groups.Gather(rows, all, count, bound.columns[i], keys.data[i], all,
                  nullptr);
  }
  if (bound.is_by_hash) {
    auto* const hashes =
      FlatVector::GetDataMutable<duckdb::hash_t>(keys.data[0]);
    const auto first = bound.FirstHash();
    for (size_t i = 0; i < count; ++i) {
      hashes[i] ^= first;
    }
  }
  keys.SetChildCardinality(count);
}

double RowsPerKeptGroup(size_t threads) {
  constexpr size_t kFewThreads = 2;
  return threads <= kFewThreads ? 2 : 5;
}

bool SeesAllGroupsSoon(std::span<const duckdb::hash_t> hashes) {
  constexpr size_t kSlotBits = 14;
  constexpr uint8_t kOften = 4;
  constexpr double kFewChunks = 8;
  constexpr double kRowsPerGroup = 3;
  std::array<uint8_t, size_t{1} << kSlotBits> times{};
  for (const auto hash : hashes) {
    auto& seen = times[hash >> (64 - kSlotBits)];
    seen += seen < kOften;
  }
  const auto groups_seen = [&](uint8_t count) {
    return static_cast<double>(absl::c_count(times, count));
  };
  const TimesDrawn seen{
    .once = groups_seen(1), .twice = groups_seen(2), .thrice = groups_seen(3)};
  return seen.once == 0 || DrawsPerRareValue(seen, kFewChunks) >= kRowsPerGroup;
}

size_t RoomyWhereCached(size_t fewest_slots, size_t cached_slots) {
  return std::max(fewest_slots, std::min(2 * fewest_slots, cached_slots));
}

void AddMissing(auto& groups, size_t count, const auto& hash_of,
                const auto& use) {
  const auto expect = [&](size_t begin) {
    const size_t end = std::min(begin + kSharedStep, count);
    for (size_t i = begin; i < end; ++i) {
      groups.Expect(hash_of(i));
    }
  };
  const auto add = [&](std::span<const size_t> missing) {
    for (const size_t i : missing) {
      groups.ExpectNew(hash_of(i));
    }
    const bool is_open = groups.StartAdding();
    size_t added = 0;
    for (const size_t i : missing) {
      const auto answer = groups.Add(hash_of(i), is_open);
      added += answer == LimitedGroups::Answer::Added;
      use(i, answer);
    }
    if (is_open) {
      groups.StopAdding(added);
    }
  };
  std::array<size_t, 2 * kSharedStep> missing;
  size_t size = 0;
  expect(0);
  for (size_t begin = 0; begin < count; begin += kSharedStep) {
    expect(begin + kSharedStep);
    const size_t end = std::min(begin + kSharedStep, count);
    for (size_t i = begin; i < end; ++i) {
      missing[size] = i;
      size += !groups.Knows(hash_of(i));
    }
    if (size >= kSharedStep) {
      add(std::span{missing}.first(kSharedStep));
      size -= kSharedStep;
      std::copy_n(missing.begin() + kSharedStep, size, missing.begin());
    }
  }
  if (size != 0) {
    add(std::span{missing}.first(size));
  }
}

void ShareNewGroups(duckdb::GroupedAggregateHashTable& table, auto& shared) {
  const auto rows = table.NewRows();
  AddMissing(
    shared, rows.size(), [&](size_t i) { return table.HashOf(rows[i]); },
    [](size_t, LimitedGroups::Answer) {});
  table.ForgetNewRows();
}

size_t AddAndShare(duckdb::GroupedAggregateHashTable& table,
                   duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                   const std::vector<duckdb::idx_t>& filter, auto& shared) {
  table.KeepNewRows(true);
  const size_t added = table.AddChunk(groups, payload, filter);
  ShareNewGroups(table, shared);
  return added;
}

void VisitVectors(std::span<duckdb::data_ptr_t> rows, const auto& visit) {
  for (size_t begin = 0; begin < rows.size(); begin += STANDARD_VECTOR_SIZE) {
    const size_t count =
      std::min<size_t>(rows.size() - begin, STANDARD_VECTOR_SIZE);
    duckdb::Vector locations{duckdb::LogicalType::POINTER,
                             duckdb::data_ptr_cast(&rows[begin]), count};
    visit(begin, count, locations);
  }
}

}  // namespace

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers) {
  std::vector<duckdb::LogicalType> types{key_types.begin(), key_types.end()};
  types.push_back(duckdb::LogicalType::POINTER);
  const std::array<duckdb::idx_t, 1> pointers{key_types.size()};
  return {OrdersByColumn(key_types, modifiers), types, pointers,
          KeyedRows::Texts::Whole};
}

std::vector<duckdb::data_ptr_t> SortedPointers(const KeyedRows& columns,
                                               TopNRows& top) {
  const auto order = top.Sort();
  std::vector<duckdb::data_ptr_t> sorted;
  if (order.empty()) {
    return sorted;
  }
  const auto* const pointers = FlatVector::GetData<duckdb::data_ptr_t>(
    top.Rows().data[columns.Output()[0]]);
  sorted.reserve(order.size());
  for (const auto row : order) {
    sorted.push_back(pointers[row]);
  }
  return sorted;
}

SlotLimit::SlotLimit(size_t slots, size_t limit, Key key,
                     std::shared_ptr<duckdb::DynamicFilterData> filter)
  : _limit{limit},
    _key{std::move(key)},
    _values{(size_t{1} << _key.bits) - 1},
    _filter{std::move(filter)},
    _found{std::make_unique<std::atomic<uint64_t>[]>(
      math::DivCeil64(slots, kWordBits))},
    _groups_at{std::make_unique<std::atomic<uint32_t>[]>(_values + 1)},
    _groups_in_block{
      std::make_unique<std::atomic<uint32_t>[]>(_values / kRanksPerBlock + 1)},
    _last{_values},
    _groups_at_next_look{limit} {
  SDB_ASSERT(limit != 0);
}

SlotLimit::~SlotLimit() {
  if (_filter) {
    _filter->Reset();
  }
}

size_t SlotLimit::RankOf(size_t slot) const {
  const size_t key = (slot >> _key.shift) & _values;
  if (key == 0) {
    return NullsFirst() ? 0 : _values;
  }
  return (Falls() ? _values - key : key - 1) + NullsFirst();
}

size_t SlotLimit::KeyAt(size_t rank) const {
  if (rank == (NullsFirst() ? 0 : _values)) {
    return 0;
  }
  const size_t value = rank - NullsFirst();
  return Falls() ? _values - value : value + 1;
}

duckdb::Value SlotLimit::ValueOf(size_t key) const {
  const auto& type = _key.least.type();
  const size_t steps = key - 1;
  if (type.id() == duckdb::LogicalTypeId::UBIGINT) {
    return duckdb::Value::UBIGINT(duckdb::UBigIntValue::Get(_key.least) +
                                  steps);
  }
  const auto least = duckdb::IntegralValue::Get(_key.least);
  return duckdb::Value::Numeric(
    type, duckdb::Hugeint::Cast<int64_t>(least) + static_cast<int64_t>(steps));
}

void SlotLimit::Add(std::span<const duckdb::sel_t> slots) {
  constexpr size_t kLooksPerLimit = 16;
  size_t added = 0;
  for (const duckdb::sel_t slot : slots) {
    if (!Reaches(slot) || IsFound(slot)) {
      continue;
    }
    const uint64_t bit = uint64_t{1} << (slot % kWordBits);
    const uint64_t before =
      _found[slot / kWordBits].fetch_or(bit, std::memory_order_relaxed);
    if ((before & bit) == 0) {
      const size_t rank = RankOf(slot);
      _groups_at[rank].fetch_add(1, std::memory_order_relaxed);
      _groups_in_block[rank / kRanksPerBlock].fetch_add(
        1, std::memory_order_relaxed);
      ++added;
    }
  }
  if (added == 0) {
    return;
  }
  _groups.fetch_add(added);
  while (_groups.load() >= _groups_at_next_look.load() &&
         !_is_looking.exchange(true)) {
    _groups_at_next_look.store(_groups.load() +
                               std::max<size_t>(_limit / kLooksPerLimit, 1));
    Tighten();
    _is_looking.store(false);
  }
}

void SlotLimit::Tighten() {
  const size_t last = _last.load(std::memory_order_relaxed);
  size_t groups = 0;
  size_t rank = 0;
  for (; rank + kRanksPerBlock <= last; rank += kRanksPerBlock) {
    const size_t with_block =
      groups +
      _groups_in_block[rank / kRanksPerBlock].load(std::memory_order_relaxed);
    if (with_block >= _limit) {
      break;
    }
    groups = with_block;
  }
  for (; rank < last; ++rank) {
    groups += _groups_at[rank].load(std::memory_order_relaxed);
    if (groups < _limit) {
      continue;
    }
    _last.store(rank, std::memory_order_relaxed);
    if (const size_t key = KeyAt(rank)) {
      _filter->SetValue(ValueOf(key));
    }
    return;
  }
}

CountedGroups::CountedGroups(duckdb::Allocator& allocator, size_t most)
  : LimitedGroups{most},
    _words{allocator, std::max(RoomyWhereCached(most / 8, size_t{1} << 17),
                               kLeastCountedWords)} {}

void CountedGroups::Expect(duckdb::hash_t hash) const {
  __builtin_prefetch(&_words.At(hash >> 6));
}

void CountedGroups::ExpectNew(duckdb::hash_t hash) const {
  __builtin_prefetch(&_words.At(hash >> 6), 1);
}

bool CountedGroups::Knows(duckdb::hash_t hash) const {
  const uint64_t word = _words.At(hash >> 6).load(std::memory_order_relaxed);
  return ((word >> (hash & 63)) & 1) != 0;
}

CountedGroups::Answer CountedGroups::Add(duckdb::hash_t hash, bool is_open) {
  auto& word = _words.At(hash >> 6);
  const uint64_t bit = uint64_t{1} << (hash & 63);
  const bool is_final = !is_open && IsFinal();
  if ((word.load(std::memory_order_relaxed) & bit) != 0) {
    return Answer::Known;
  }
  if (is_final) {
    return Answer::Refused;
  }
  if ((word.fetch_or(bit, std::memory_order_relaxed) & bit) != 0) {
    return Answer::Known;
  }
  return is_open ? Answer::Added : Answer::Refused;
}

SharedGroups::SharedGroups(duckdb::Allocator& allocator, size_t most,
                           size_t threads)
  : LimitedGroups{most}, _tags{allocator, SlotsFor(most, threads)} {}

size_t SharedGroups::MostGroups(size_t most, size_t threads) {
  return most + kSharedStep * threads;
}

size_t SharedGroups::SlotsFor(size_t most, size_t threads) {
  return std::bit_ceil(
    RoomyWhereCached(2 * MostGroups(most, threads), size_t{1} << 22));
}

double SharedGroups::PartOfLookupsMissed(size_t most, size_t threads) {
  constexpr double kPartOfCache = 0.5;
  const auto cached =
    kPartOfCache * static_cast<double>(CpuGroups::OfProcess().CacheBytes());
  const auto bytes =
    static_cast<double>(SlotsFor(most, threads) * sizeof(uint16_t));
  return 1 - std::min(1.0, cached / bytes);
}

void SharedGroups::Expect(duckdb::hash_t hash) const {
  __builtin_prefetch(&_tags.At(hash));
}

void SharedGroups::ExpectNew(duckdb::hash_t hash) const {
  __builtin_prefetch(&_tags.At(hash), 1);
}

bool SharedGroups::Knows(duckdb::hash_t hash) const {
  const uint16_t tag = TagOf(hash);
  for (size_t at = hash;; ++at) {
    const uint16_t held = _tags.At(at).load(std::memory_order_relaxed);
    if (held == tag || !IsGroup(held)) {
      return held == tag;
    }
  }
}

SharedGroups::Answer SharedGroups::Add(duckdb::hash_t hash, bool is_open) {
  const uint16_t tag = TagOf(hash);
  for (size_t at = hash;; ++at) {
    auto& slot = _tags.At(at);
    uint16_t held = slot.load(std::memory_order_relaxed);
    if (held == kFree &&
        slot.compare_exchange_strong(held, is_open ? tag : kRefused,
                                     std::memory_order_relaxed)) {
      return is_open ? Answer::Added : Answer::Refused;
    }
    if (held == tag) {
      return Answer::Known;
    }
    if (held == kRefused) {
      return Answer::Refused;
    }
  }
}

size_t SharedGroups::SelectKnown(std::span<const duckdb::hash_t> hashes,
                                 duckdb::SelectionVector& sel) const {
  SDB_ASSERT(hashes.size() <= STANDARD_VECTOR_SIZE);
  std::array<uint16_t, STANDARD_VECTOR_SIZE> rows;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> held;
  std::array<uint16_t, STANDARD_VECTOR_SIZE> others;
  size_t known = 0;
  size_t count = hashes.size();
  for (size_t step = 0; count != 0; ++step) {
    size_t of_groups = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto row = step == 0 ? static_cast<uint16_t>(i) : others[i];
      const uint16_t slot =
        _tags.At(hashes[row] + step).load(std::memory_order_relaxed);
      rows[of_groups] = row;
      held[of_groups] = slot;
      of_groups += IsGroup(slot);
    }
    count = 0;
    for (size_t i = 0; i < of_groups; ++i) {
      const uint16_t row = rows[i];
      const bool is_known = held[i] == TagOf(hashes[row]);
      sel.set_index(known, row);
      known += is_known;
      others[count] = row;
      count += !is_known;
    }
  }
  return known;
}

CountingRound::CountingRound(duckdb::Allocator& allocator, size_t limit,
                             duckdb::SortKeyBoundary& boundary)
  : _allocator{allocator},
    _few{allocator, 2 * limit + 4 * kLeastCountedWords},
    _rows{limit, boundary} {}

void CountingRound::MarkNew(std::span<const duckdb::hash_t> hashes,
                            std::span<uint8_t> is_new,
                            std::vector<size_t>& refused) {
  using Answer = LimitedGroups::Answer;
  refused.clear();
  absl::c_fill(is_new, uint8_t{0});
  AddMissing(
    _few, hashes.size(), [&](size_t i) { return hashes[i]; },
    [&](size_t i, Answer answer) {
      is_new[i] = answer == Answer::Added;
      if (answer == Answer::Refused) {
        refused.push_back(i);
      }
    });
  if (refused.empty()) {
    return;
  }
  auto& more = *_more.Get([&] {
    return std::make_unique<CountedGroups>(_allocator, 4 * _few.Most());
  });
  more.Prepare();
  bool is_full = false;
  AddMissing(
    more, refused.size(), [&](size_t i) { return hashes[refused[i]]; },
    [&](size_t i, Answer answer) {
      is_new[refused[i]] = answer == Answer::Added;
      is_full |= answer == Answer::Refused;
    });
  if (is_full) {
    _is_full.store(true, std::memory_order_relaxed);
  }
}

KnownGroups::Round KnownGroups::RoundAfter(const Round& last) {
  std::unique_lock guard{_mutex, std::try_to_lock};
  if (!guard) {
    {
      const absl::ReaderMutexLock reads{_mutex};
      if (_newest != last) {
        return _newest;
      }
    }
    guard.lock();
  }
  if (_newest == last) {
    _newest = std::make_shared<CountingRound>(_allocator, _limit, _boundary);
  }
  return _newest;
}

void KnownGroups::Reset() {
  const absl::MutexLock guard{_mutex};
  _newest.reset();
}

size_t GroupCounter::Count(std::span<const duckdb::hash_t> hashes,
                           std::span<const Step> steps) {
  while (!_round || _round->IsFull()) {
    _round = _known.RoundAfter(_round);
    _round->Prepare();
    _points.clear();
  }
  _is_new.resize(hashes.size());
  _round->MarkNew(hashes, _is_new, _refused);
  size_t found = 0;
  auto begin = _is_new.cbegin();
  for (const auto& step : steps) {
    const auto end = _is_new.cbegin() + step.end;
    if (const size_t groups = std::accumulate(begin, end, size_t{0})) {
      _points.push_back({step.last_key, groups});
      found += groups;
    }
    begin = end;
  }
  TryAddPoints();
  return found;
}

GroupSample::GroupSample(duckdb::Allocator& allocator, size_t groups)
  : _step{std::bit_floor(std::max<size_t>(groups / kSampledGroups, 1))},
    _wanted{(groups - groups / 8) / _step},
    _found{allocator, 2 * groups / _step} {
  _found.Prepare();
}

void GroupSample::Add(std::span<const duckdb::hash_t> hashes) {
  while (!hashes.empty() && !HasAll()) {
    const auto some = hashes.first(std::min(hashes.size(), kSharedStep));
    size_t added = 0;
    for (const auto hash : some) {
      if (((hash >> 32) & (_step - 1)) == 0) {
        added += _found.Add(hash, true) == LimitedGroups::Answer::Added;
      }
    }
    _found.Count(added);
    hashes = hashes.subspan(some.size());
  }
}

KnownRanges::Answer KnownRanges::Take(const std::string& first,
                                      const std::string& end,
                                      const std::optional<std::string>& bound) {
  SDB_ASSERT(first < end);
  const std::unique_lock guard{_mutex, std::try_to_lock};
  if (!guard) {
    return Answer::Busy;
  }
  while (bound && !_first_by_end.empty() &&
         std::prev(_first_by_end.end())->second > *bound) {
    _first_by_end.erase(std::prev(_first_by_end.end()));
  }
  const auto next = _first_by_end.upper_bound(first);
  if (next != _first_by_end.end() && next->second < end) {
    return Answer::Overlaps;
  }
  _first_by_end.try_emplace(next, end, first);
  return Answer::Taken;
}

void KnownRanges::Reset() {
  const absl::MutexLock guard{_mutex};
  _first_by_end.clear();
}

GroupBound::GroupBound(duckdb::Allocator& allocator,
                       std::span<const duckdb::LogicalType> group_types,
                       const duckdb::GroupLimit& group_limit)
  : is_by_hash{group_limit.by_hash},
    columns{BoundColumns(group_limit, group_types.size())},
    limit{group_limit.limit.GetIndex()},
    keys{
      KeysOf(group_types, columns, group_limit.KeyOrder(columns.size()), {})},
    keys_of_rows{
      KeysOf(group_types, columns, group_limit.KeyOrder(columns.size()),
             std::array{duckdb::LogicalType{duckdb::LogicalTypeId::POINTER}})},
    boundary{keys.OrderTypes()[0], keys.OrderModifiers()[0],
             group_limit.filter},
    rows_in_ranges{limit, boundary},
    known_groups{allocator, limit, boundary},
    sample{std::make_unique<GroupSample>(allocator, limit)},
    _allocator{allocator} {}

bool GroupBound::Contains(const std::string& key) const {
  const auto last = boundary.Key().Newest();
  return !last || key <= *last;
}

void GroupBound::Reset() {
  boundary.Reset();
  ranges.Reset();
  rows_in_ranges.Reset();
  known_groups.Reset();
  sample = std::make_unique<GroupSample>(_allocator, limit);
  _first_hash.store(kUnknown, std::memory_order_relaxed);
}

void GroupBound::ChooseFirstHash(std::span<const duckdb::hash_t> hashes) {
  constexpr size_t kRangeBits = 3;
  constexpr size_t kShift = 64 - kRangeBits;
  std::array<size_t, 1 << kRangeBits> rows{};
  for (const auto hash : hashes) {
    ++rows[hash >> kShift];
  }
  std::array<size_t, rows.size()> weights{};
  for (size_t range = 0; range < rows.size(); ++range) {
    for (size_t distance = 0; distance < rows.size(); ++distance) {
      weights[range] += rows[range ^ distance] * (rows.size() - distance);
    }
  }
  const auto lightest =
    static_cast<duckdb::hash_t>(absl::c_min_element(weights) - weights.begin());
  auto unknown = kUnknown;
  _first_hash.compare_exchange_strong(unknown, lightest << kShift,
                                      std::memory_order_relaxed);
}

GroupBoundFilter::GroupBoundFilter(duckdb::Allocator& allocator,
                                   const GroupBound& bound)
  : _allocator{allocator},
    _bound{bound},
    _filter{allocator, bound.keys.OrderTypes(), bound.keys.OrderModifiers()} {}

size_t GroupBoundFilter::Select(duckdb::DataChunk& keys,
                                duckdb::SelectionVector& sel) {
  if (!_bound.boundary.Key().HasValue()) {
    return keys.size();
  }
  return _filter.Select(_bound.boundary, keys, true, sel);
}

size_t GroupBoundFilter::Select(const duckdb::TupleDataCollection& groups,
                                duckdb::Vector& rows, size_t count,
                                duckdb::SelectionVector& sel) {
  if (!_bound.boundary.Key().HasValue()) {
    return count;
  }
  if (_gathered.ColumnCount() == 0) {
    _gathered.Initialize(_allocator, _bound.keys.OrderTypes());
  }
  GatherKeys(_bound, groups, rows, count, _gathered);
  _filter.TakeNewest(_bound.boundary);
  return _filter.Select(_bound.boundary, _gathered, true, sel);
}

void GroupBoundFilter::Keep(const duckdb::TupleDataCollection& groups,
                            std::vector<duckdb::data_ptr_t>& rows) {
  duckdb::SelectionVector sel{STANDARD_VECTOR_SIZE};
  std::array<duckdb::data_ptr_t, STANDARD_VECTOR_SIZE> selected;
  size_t kept = 0;
  VisitVectors(
    rows, [&](size_t begin, size_t count, duckdb::Vector& locations) {
      const size_t size = Select(groups, locations, count, sel);
      if (size != count) {
        for (size_t i = 0; i < size; ++i) {
          selected[i] = rows[begin + sel.get_index(i)];
        }
        std::copy_n(selected.begin(), size, rows.begin() + kept);
      } else if (kept != begin) {
        std::copy_n(rows.begin() + begin, count, rows.begin() + kept);
      }
      kept += size;
    });
  rows.resize(kept);
}

double GroupBoundFilter::KeptPart(const duckdb::TupleDataCollection& groups,
                                  std::vector<duckdb::data_ptr_t> sample) {
  const auto sampled = static_cast<double>(sample.size());
  Keep(groups, sample);
  return static_cast<double>(sample.size()) / sampled;
}

double GroupBoundFilter::KeptPart(
  const duckdb::GroupedAggregateHashTable& table) {
  constexpr size_t kSampled = 256;
  std::vector<duckdb::data_ptr_t> rows(kSampled);
  rows.resize(table.GroupRows(rows.data(), rows.size()));
  return KeptPart(*table.GetPartitionedData().GetPartitions()[0],
                  std::move(rows));
}

std::vector<duckdb::data_ptr_t> GroupBoundFilter::RowsOf(
  duckdb::GroupedAggregateHashTable& table) {
  auto rows = table.AllRows();
  Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  return rows;
}

bool ComeInOrder(duckdb::Allocator& allocator, const GroupBound& bound,
                 duckdb::GroupedAggregateHashTable& table) {
  constexpr size_t kSampled = 64;
  constexpr size_t kLeastInOrder = 56;
  if (bound.is_by_hash) {
    return false;
  }
  std::array<duckdb::data_ptr_t, kSampled> rows;
  size_t sampled = 0;
  size_t visited = 0;
  const duckdb::TupleDataCollection* partition = nullptr;
  table.VisitRows([&](const duckdb::TupleDataCollection& groups,
                      const duckdb::Vector& locations, size_t count) {
    if (partition && partition != &groups) {
      return;
    }
    partition = &groups;
    const auto* const first =
      FlatVector::GetData<duckdb::data_ptr_t>(locations);
    const auto position = [&] { return sampled * groups.Count() / kSampled; };
    for (; sampled != kSampled && position() < visited + count; ++sampled) {
      rows[sampled] = first[position() - visited];
    }
    visited += count;
  });
  if (visited < kSampled) {
    return false;
  }
  auto types = bound.keys.OrderTypes();
  types.push_back(duckdb::LogicalType::POINTER);
  duckdb::DataChunk gathered;
  gathered.Initialize(allocator, types);
  duckdb::DataChunk keyed;
  bound.keys.Initialize(allocator, keyed);
  duckdb::Vector locations{duckdb::LogicalType::POINTER,
                           duckdb::data_ptr_cast(rows.data()), kSampled};
  GatherKeys(bound, *partition, locations, kSampled, gathered);
  bound.keys.Fill(gathered, gathered, keyed);
  size_t rises = 0;
  size_t falls = 0;
  auto last = bound.keys.SortKeyOf(keyed, 0);
  for (size_t i = 1; i < kSampled; ++i) {
    auto key = bound.keys.SortKeyOf(keyed, i);
    rises += last <= key;
    falls += key <= last;
    last = std::move(key);
  }
  return std::max(rises, falls) >= kLeastInOrder;
}

GroupLimiter CheapestLimiter(const LimitedInput& input) {
  struct Costs {
    size_t most_threads;
    bool may_share_cores;
    bool may_share_caches;
    bool merges_tables;
    double compare;
    double new_within_bound;
    double row_within_bound;
    double frequent_within_bound;
    double lookup;
    double shared_group;
    double frequent_of_first_groups;
    double rare;
    double frequent;
  };
  constexpr size_t kMost = std::numeric_limits<size_t>::max();
  constexpr std::array kNanosecondsPerRow{
    Costs{1, true, true, false, 1.2, 21, 4.7, 2.1, 3.4, 4.2, 0.2, 18, 3},
    Costs{2, true, false, false, 0.63, 47, 26, 3.8, 2, 15, 2.8, 25, 3.2},
    Costs{2, true, true, false, 0.92, 51, 20, 2.8, 1.8, 14, 2.8, 23, 3.3},
    Costs{4, true, true, true, 1.1, 54, 12, 2.7, 1.6, 17, 6.3, 16, 4},
    Costs{kMost, false, true, true, 0.81, 100, 15, 3.2, 1.5, 16, 8.1, 29, 4.2},
    Costs{kMost, true, true, true, 3.2, 460, 38, 3, 4.3, 68, 7.6, 150, 7.2},
  };
  constexpr double kNarrowRowBytes = 32;
  constexpr double kPartOfMerge = 0.4;
  constexpr double kRowsPerRowWithinBound = 1.45;
  constexpr double kRowsPerOrderedGroup = 0.2;
  constexpr double kRowsPerMissedLookup = 0.5;
  const auto& costs =
    *absl::c_find_if(kNanosecondsPerRow, [&](const Costs& row) {
      return input.threads <= row.most_threads &&
             (row.may_share_cores || !input.threads_share_cores) &&
             (row.may_share_caches || !input.threads_share_caches);
    });
  const double rows_per_group = input.rows_per_group;
  const double wanted = std::min(1.0, input.part_of_groups);
  SDB_ASSERT(rows_per_group >= 1 && wanted > 0);
  const double narrow_rows =
    std::max(1.0, static_cast<double>(input.row_bytes) / kNarrowRowBytes);
  const double width =
    costs.merges_tables ? narrow_rows : (1 + narrow_rows) / 2;
  const double rare = width * costs.rare;
  const double frequent_part = 1 - input.rare_part;

  const double new_within = wanted * (1 - std::log(wanted)) / rows_per_group;
  const double rows_within = PartWithinBound(wanted, rows_per_group);
  const double of_rare_within =
    input.is_partitioned ? costs.shared_group * new_within +
                             kRowsPerRowWithinBound * rare * rows_within
                         : width * (costs.new_within_bound * new_within +
                                    costs.row_within_bound * rows_within);
  const double of_bound =
    costs.compare +
    input.rare_part * (of_rare_within + input.saved_work * rows_within) +
    frequent_part * input.part_of_frequent_within_bound *
      (costs.frequent_within_bound + input.saved_work);

  const double before_last = 1 - std::pow(1 - wanted, 1 / rows_per_group);
  const double of_first_groups =
    costs.lookup +
    kRowsPerMissedLookup * costs.rare * input.part_of_lookups_missed +
    input.saved_work + frequent_part * costs.frequent_of_first_groups +
    input.rare_part * (rare * (before_last + wanted * (1 - before_last)) +
                       costs.shared_group * wanted / rows_per_group);

  const double part_of_merge = costs.merges_tables ? kPartOfMerge : 0;
  const double without_limit = input.in_key_order
                                 ? 1 + kRowsPerOrderedGroup / rows_per_group
                                 : 1 - part_of_merge * (1 - wanted);
  const double of_none = input.saved_work + frequent_part * costs.frequent +
                         input.rare_part * rare * without_limit;

  const bool takes_first = !input.in_key_order && of_first_groups <= of_none;
  if (input.has_bound &&
      of_bound <= (takes_first ? of_first_groups : of_none)) {
    return GroupLimiter::Bound;
  }
  return takes_first ? GroupLimiter::FirstGroups : GroupLimiter::None;
}

RowSample::RowSample(double input_rows, size_t threads)
  : _input_rows{input_rows},
    _wanted{std::max(kLeast, static_cast<size_t>(4 * std::sqrt(input_rows)))},
    _most_of_chunk{std::clamp<size_t>(math::DivCeil64(4 * _wanted, threads),
                                      kSharedStep, STANDARD_VECTOR_SIZE)},
    _mask{std::bit_ceil(5 * (_wanted + threads * _most_of_chunk) / 4) - 1},
    _slots{std::make_unique<Slot[]>(_mask + 1)} {}

template<typename Use>
void RowSample::Find(duckdb::hash_t hash, const Use& use) const {
  size_t at = hash >> std::countl_zero(_mask);
  auto held = _slots[at].load(std::memory_order_relaxed);
  while (true) {
    if (held != 0 && (held & ~kRepeats) != TagOf(hash)) {
      at = (at + 1) & _mask;
      held = _slots[at].load(std::memory_order_relaxed);
    } else if (use(_slots[at], held)) {
      return;
    }
  }
}

void RowSample::Add(std::span<const duckdb::hash_t> hashes, size_t rows) {
  const auto some = hashes.first(std::min(hashes.size(), _most_of_chunk));
  std::array<int64_t, kMostCounted> more{};
  for (const auto hash : some) {
    Find(hash, [&](Slot& slot, uint16_t& held) {
      const size_t seen = TimesSeen(held);
      if (seen == kMostCounted) {
        return true;
      }
      const auto sees = static_cast<uint16_t>(TagOf(hash) + seen);
      if (!slot.compare_exchange_weak(held, sees, std::memory_order_relaxed)) {
        return false;
      }
      if (seen != 0) {
        --more[seen - 1];
      }
      ++more[seen];
      return true;
    });
  }
  for (size_t i = 0; i < more.size(); ++i) {
    _groups[i].fetch_add(more[i], std::memory_order_relaxed);
  }
  _rows.fetch_add(rows * some.size() / hashes.size(),
                  std::memory_order_relaxed);
  _sampled.fetch_add(some.size(), std::memory_order_relaxed);
}

bool RowSample::IsFrequent(duckdb::hash_t hash) const {
  bool is_frequent = false;
  Find(hash, [&](const Slot&, uint16_t held) {
    is_frequent = TimesSeen(held) >= kOften;
    return true;
  });
  return is_frequent;
}

RowSample::Groups RowSample::Seen() const {
  Groups groups;
  absl::c_transform(
    _groups, groups.seen.begin(), [](const std::atomic<int64_t>& count) {
      return std::max<int64_t>(count.load(std::memory_order_relaxed), 0);
    });
  return groups;
}

bool RowSample::KnowsEnough() const {
  constexpr size_t kEnoughSeenTwice = 128;
  constexpr double kEnoughPairs = 16;
  constexpr size_t kMostForFewRare = 4;
  const auto groups = Seen();
  const size_t sampled = _sampled.load(std::memory_order_relaxed);
  if (groups.Twice() >= kEnoughSeenTwice ||
      absl::c_accumulate(groups.seen, size_t{0}) >= _wanted) {
    return true;
  }
  const double pairs =
    static_cast<double>(groups.RareRows()) *
    static_cast<double>(_rows.load(std::memory_order_relaxed));
  return sampled >= kLeast && (pairs >= kEnoughPairs * _input_rows ||
                               sampled >= kMostForFewRare * _wanted);
}

bool RowSample::LooksEven() const {
  const auto groups = Seen();
  return _sampled.load(std::memory_order_relaxed) >= kLeast &&
         groups.RareGroups() == absl::c_accumulate(groups.seen, size_t{0});
}

double RowSample::RarePart() const {
  const auto sampled = _sampled.load(std::memory_order_relaxed);
  return std::min(
    1.0, static_cast<double>(Seen().RareRows()) / static_cast<double>(sampled));
}

double RowSample::RowsPerRareGroup(double deviations) const {
  const auto groups = Seen();
  if (groups.Once() == 0) {
    return _input_rows;
  }
  const auto twice = static_cast<double>(groups.Twice());
  return DrawsPerRareValue(
    {.once = static_cast<double>(groups.Once()),
     .twice = std::max(0.0, twice + deviations * std::sqrt(twice + 1)),
     .thrice = static_cast<double>(groups.Thrice())},
    _input_rows / static_cast<double>(_rows.load(std::memory_order_relaxed)));
}

std::vector<duckdb::data_ptr_t> FirstRows(
  duckdb::ClientContext& context, const GroupBound& bound,
  const duckdb::TupleDataCollection& groups,
  std::span<duckdb::data_ptr_t> rows) {
  std::vector<duckdb::data_ptr_t> first;
  if (rows.empty()) {
    return first;
  }
  auto& allocator = duckdb::BufferAllocator::Get(context);
  duckdb::DataChunk keys;
  keys.Initialize(allocator, bound.keys.OrderTypes());
  duckdb::DataChunk keyed;
  bound.keys.Initialize(allocator, keyed);
  duckdb::DataChunk all;
  all.Initialize(
    allocator, bound.keys.Types(),
    std::bit_ceil(std::max<size_t>(rows.size(), STANDARD_VECTOR_SIZE)));
  bound.keys.BorrowTexts(all);
  VisitVectors(rows, [&](size_t, size_t count, duckdb::Vector& locations) {
    context.InterruptCheck();
    GatherKeys(bound, groups, locations, count, keys);
    bound.keys.Fill(keys, keys, keyed);
    all.Append(keyed);
  });
  const auto sorted = BatchKeys{bound.keys, bound.limit}.SortFirst(
    all, 0, [&] { context.InterruptCheck(); });
  first.reserve(sorted.size());
  for (const auto row : sorted) {
    first.push_back(rows[row]);
  }
  return first;
}

void SelectedGroups::Slice(duckdb::DataChunk& groups,
                           duckdb::DataChunk& payload,
                           const duckdb::SelectionVector& sel, size_t count) {
  if (count == groups.size()) {
    _taken_groups = &groups;
    _taken_payload = &payload;
    return;
  }
  if (_groups.ColumnCount() == 0) {
    _groups.InitializeEmpty(groups.GetTypes());
    _payload.InitializeEmpty(payload.GetTypes());
  }
  _groups.Slice(groups, sel, count);
  _payload.Slice(payload, sel, count);
  _taken_groups = &_groups;
  _taken_payload = &_payload;
}

void SelectedGroups::Take(duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                          const duckdb::SelectionVector& sel, size_t count) {
  Slice(groups, payload, sel, count);
  _taken_hashes = nullptr;
  if (!duckdb::GroupedAggregateHashTable::MayBeCompressed(*_taken_groups)) {
    Hash();
  }
}

void SelectedGroups::AppendTo(duckdb::DataChunk& groups,
                              duckdb::DataChunk& payload) const {
  groups.Append(*_taken_groups);
  if (payload.ColumnCount() != 0) {
    payload.Append(*_taken_payload);
  }
}

void SelectedGroups::Hash() {
  _runs.Hash(*_taken_groups, *_taken_payload, _hashes);
  _taken_runs = &_runs;
  _taken_hashes = &_hashes;
}

std::span<const duckdb::hash_t> SelectedGroups::HashesOfRuns() {
  if (_taken_hashes == nullptr) {
    Hash();
  }
  _taken_hashes->Flatten();
  return {FlatVector::GetData<duckdb::hash_t>(*_taken_hashes),
          _taken_runs->count};
}

duckdb::DataChunk& SelectedGroups::GroupsOfRuns() {
  if (_taken_hashes == nullptr) {
    Hash();
  }
  return CountOfRuns() == Count() ? *_taken_groups : _taken_runs->groups;
}

void SelectedGroups::Take(duckdb::DataChunk& groups, duckdb::Vector& hashes,
                          duckdb::DataChunk& payload,
                          const duckdb::SelectionVector& sel, size_t count) {
  Slice(groups, payload, sel, count);
  if (count == groups.size()) {
    _runs.count = count;
    _taken_runs = &_runs;
    _taken_hashes = &hashes;
    return;
  }
  TakeHashes(hashes, sel, count);
}

void SelectedGroups::TakeHashes(const duckdb::Vector& hashes,
                                const duckdb::SelectionVector& sel,
                                size_t count) {
  const auto* const from = FlatVector::GetData<duckdb::hash_t>(hashes);
  auto* const to = FlatVector::GetDataMutable<duckdb::hash_t>(_selected_hashes);
  for (size_t i = 0; i < count; ++i) {
    to[i] = from[sel.get_index(i)];
  }
  FlatVector::SetSize(_selected_hashes, count);
  _runs.count = count;
  _taken_runs = &_runs;
  _taken_hashes = &_selected_hashes;
}

void SelectedGroups::TakeRuns(duckdb::DataChunk& groups,
                              duckdb::DataChunk& payload,
                              duckdb::GroupRuns& runs, duckdb::Vector& hashes,
                              const duckdb::SelectionVector& sel,
                              size_t count) {
  if (count == runs.count) {
    _taken_groups = &groups;
    _taken_payload = &payload;
    _taken_runs = &runs;
    _taken_hashes = &hashes;
    return;
  }
  if (runs.count == groups.size()) {
    Take(groups, hashes, payload, sel, count);
    return;
  }
  if (!_rows.IsSet()) {
    _rows.Initialize(STANDARD_VECTOR_SIZE);
    _first_rows.Initialize(STANDARD_VECTOR_SIZE);
  }
  if (_runs.groups.ColumnCount() == 0) {
    _runs.groups.InitializeEmpty(groups.GetTypes());
  }
  size_t rows = 0;
  for (size_t i = 0; i < count; ++i) {
    const auto run = sel.get_index(i);
    const size_t begin = runs.starts.get_index(run);
    const size_t end = runs.starts.get_index(run + 1);
    _runs.starts.set_index(i, rows);
    _first_rows.set_index(i, begin);
    for (size_t row = begin; row < end; ++row) {
      _rows.set_index(rows++, row);
    }
  }
  _runs.starts.set_index(count, rows);
  _runs.groups.Slice(groups, _first_rows, count);
  TakeHashes(hashes, sel, count);
  Slice(groups, payload, _rows, rows);
}

size_t SelectedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                             const std::vector<duckdb::idx_t>& filter) {
  return _taken_hashes == nullptr
           ? table.AddChunk(*_taken_groups, *_taken_payload, filter)
           : table.AddChunk(*_taken_groups, *_taken_runs, *_taken_hashes,
                            *_taken_payload, filter);
}

GroupsInBound::GroupsInBound(duckdb::Allocator& allocator, GroupBound& bound)
  : _allocator{allocator},
    _bound{bound},
    _filter{allocator, bound},
    _batch_keys{bound.keys, bound.limit} {
  _keys.InitializeEmpty(bound.keys.OrderTypes());
}

void GroupsInBound::ReadKeys(duckdb::DataChunk& groups) {
  if (!_bound.is_by_hash) {
    _keys.ReferenceColumns(groups, _bound.columns);
    return;
  }
  groups.Hash(_hashes);
  _hashes.Flatten();
  const std::span hashes{FlatVector::GetData<duckdb::hash_t>(_hashes),
                         groups.size()};
  if (!_bound.KnowsFirstHash()) {
    _bound.ChooseFirstHash(hashes);
  }
  auto* const distances =
    FlatVector::GetDataMutable<duckdb::hash_t>(_distances);
  const auto first = _bound.FirstHash();
  for (size_t i = 0; i < hashes.size(); ++i) {
    distances[i] = hashes[i] ^ first;
  }
  FlatVector::SetSize(_distances, hashes.size());
  _keys.data[0].Reference(_distances);
  _keys.SetChildCardinality(hashes.size());
}

size_t GroupsInBound::Select(duckdb::DataChunk& groups,
                             duckdb::DataChunk& payload) {
  const bool narrows = _narrows && groups.size() > 2 * _bound.limit;
  const bool has_keys = narrows || _bound.boundary.Key().HasValue() ||
                        (_bound.is_by_hash && !_bound.KnowsFirstHash());
  _count = groups.size();
  if (has_keys) {
    ReadKeys(groups);
    _count = _filter.Select(_keys, _sel);
  }
  if (narrows && _count > 2 * _bound.limit) {
    const size_t left = Narrow(_count);
    _narrows = 2 * left <= _count;
    _count = left;
  }
  if (_count == 0) {
    return 0;
  }
  const bool takes_values =
    _count == groups.size() &&
    duckdb::GroupedAggregateHashTable::MayBeCompressed(groups);
  if (_bound.is_by_hash && has_keys && !takes_values) {
    _selected.Take(groups, _hashes, payload, _sel, _count);
  } else {
    _selected.Take(groups, payload, _sel, _count);
  }
  return _count;
}

size_t GroupsInBound::Narrow(size_t count) {
  constexpr size_t kBits = 64;
  const bool is_whole = count == _keys.size();
  if (!is_whole) {
    _keys.Slice(_sel, count);
  }
  if (_keyed.ColumnCount() == 0) {
    _bound.keys.Initialize(_allocator, _keyed);
  }
  _bound.keys.Fill(_keys, _keys, _keyed);
  const auto first = _batch_keys.RowsOfFirstGroups(_keyed);
  if (first.size() == count) {
    return count;
  }
  _bound.boundary.Update(
    duckdb::string_t{_bound.keys.SortKeyOf(_keyed, first.back().row)});
  std::array<uint64_t, STANDARD_VECTOR_SIZE / kBits> is_first{};
  for (const auto& item : first) {
    is_first[item.row / kBits] |= uint64_t{1} << (item.row % kBits);
  }
  return _sel.SelectMask(is_first.data(), count, is_whole ? nullptr : &_sel);
}

duckdb::DataChunk& GroupsInBound::KeysOfRuns() {
  ReadKeys(_selected.GroupsOfRuns());
  return _keys;
}

double GroupsInBound::PartOfFrequentWithin(const RowSample& sample,
                                           double part_of_groups) {
  const auto hashes = HashesOfRuns();
  std::array<uint8_t, STANDARD_VECTOR_SIZE> are_frequent;
  for (size_t i = 0; i < hashes.size(); ++i) {
    are_frequent[i] = sample.IsFrequent(hashes[i]);
  }
  ReadKeys(_selected.GroupsOfRuns());
  if (_keyed.ColumnCount() == 0) {
    _bound.keys.Initialize(_allocator, _keyed);
  }
  _bound.keys.Fill(_keys, _keys, _keyed);
  return _batch_keys.PartUpTo(_keyed, std::min(part_of_groups, 1.0),
                              are_frequent);
}

size_t GroupsInBound::AddTo(duckdb::GroupedAggregateHashTable& table,
                            const std::vector<duckdb::idx_t>& filter) {
  const size_t created = _selected.AddTo(table, filter);
  _narrows |= created > 2 * _bound.limit;
  return created;
}

void FrequentGroups::Find(std::span<const duckdb::hash_t> hashes) {
  constexpr size_t kLeastVotes = 8;
  constexpr size_t kRowsPerVote = 100;
  std::array<uint16_t, kSlots> votes{};
  for (const auto hash : hashes) {
    const size_t slot = SlotOf(hash);
    if (votes[slot] == 0) {
      _hashes[slot] = hash;
    }
    votes[slot] += _hashes[slot] == hash ? 1 : -1;
  }
  const auto least = std::max(kLeastVotes, hashes.size() / kRowsPerVote);
  for (size_t slot = 0; slot < kSlots; ++slot) {
    if (votes[slot] < least) {
      _hashes[slot] = slot == 0 ? kNoneInFirstSlot : 0;
    }
  }
}

void GroupsInBound::SplitByHash(size_t radix_bits) {
  const auto hashes = _selected.HashesOfRuns();
  _rare_parts = size_t{1} << radix_bits;
  const auto part_of = [&](duckdb::hash_t hash) {
    return _frequent.Has(hash)
             ? _rare_parts
             : duckdb::RadixPartitioning::ApplyMask(hash, radix_bits);
  };
  const std::span ends{_parts.data() + 1, _rare_parts + 1};
  absl::c_fill(_parts, 0);
  for (const auto hash : hashes) {
    ++ends[part_of(hash)];
  }
  std::exclusive_scan(ends.begin(), ends.end(), ends.begin(), uint16_t{0});
  for (size_t run = 0; run != hashes.size(); ++run) {
    _runs_by_part.set_index(ends[part_of(hashes[run])]++, run);
  }
}

SelectedGroups& GroupsInBound::TakeParts(size_t begin, size_t end) {
  const size_t runs = _parts[end] - _parts[begin];
  const duckdb::SelectionVector sel{_runs_by_part.data() + _parts[begin], runs};
  _part.TakeRuns(_selected, sel, runs);
  return _part;
}

BoundedGroups::BoundedGroups(duckdb::Allocator& allocator, GroupBound& bound,
                             size_t threads, size_t parts)
  : _allocator{allocator},
    _bound{bound},
    _own_rows{bound.limit, bound.boundary},
    _counter{bound.known_groups},
    _filter{allocator, bound},
    _may_start_alone{parts == 1 && bound.limit <= STANDARD_VECTOR_SIZE},
    _most_uncounted{parts == 1 ? size_t{16} : 0},
    _batch_rows{std::clamp<size_t>(bound.limit / (kBatchesPerLimit * parts), 1,
                                   STANDARD_VECTOR_SIZE)},
    _counted_rows{
      std::max({4 * bound.limit / threads, _batch_rows, kLeastCountedRows})},
    _batch_keys{bound.keys, bound.limit} {
  auto types = bound.keys.OrderTypes();
  types.push_back(duckdb::LogicalType::POINTER);
  _gathered.Initialize(allocator, types);
  bound.keys.Initialize(allocator, _keyed);
  constexpr size_t kFewThreads = 2;
  if (bound.is_by_hash) {
    StartCounting(Counting::ByHash);
  } else if (threads == 1 || (threads <= kFewThreads && _may_start_alone)) {
    StartAlone();
  } else {
    StartCounting(Counting::InRanges);
  }
}

void BoundedGroups::StartAlone() {
  _counting = Counting::Alone;
  _knows_first_key = false;
  _knows_last_key = false;
}

void BoundedGroups::StartCounting(Counting counting) {
  _counting = counting;
  if (_batch.ColumnCount() == 0) {
    _batch.Initialize(_allocator, _bound.keys.Types(),
                      2 * STANDARD_VECTOR_SIZE);
    _bound.keys.BorrowTexts(_batch);
  }
}

template<typename Groups>
size_t BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                            Groups& groups,
                            const std::vector<duckdb::idx_t>& filter,
                            size_t rows_in_bound) {
  const bool waits_for_limit = _counting == Counting::Alone && !_own;
  TryAddPoints();
  table.KeepNewRows(!_keeps_all && !waits_for_limit);
  const size_t created = groups.AddTo(table, filter);
  const bool is_counted = std::exchange(_is_counted, false);
  _finds_new_groups = 2 * created >= groups.CountOfRuns();
  _passed_rows += rows_in_bound;
  if (created == 0 || _keeps_all) {
    return created;
  }
  if (waits_for_limit) {
    CountAlone(table, created);
    return created;
  }
  if (is_counted) {
    if (_own) {
      AddToOwn(table);
    }
    table.ForgetNewestRows(created);
    return created;
  }
  _offered += created * STANDARD_VECTOR_SIZE / rows_in_bound;
  Sample(table, created);
  const size_t held = table.Count();
  const bool reaches_limit = held >= _bound.limit &&
                             held < _bound.limit + created &&
                             !table.SkipsLookups();
  if (reaches_limit || HasEnoughNewGroups(table)) {
    ReadNewGroups(table);
  }
  if (reaches_limit && !_own && _knows_last_key) {
    _bound.boundary.Update(duckdb::string_t{_last_key});
  }
  return created;
}

template size_t BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable&,
                                     GroupsInBound&,
                                     const std::vector<duckdb::idx_t>&, size_t);
template size_t BoundedGroups::AddTo(duckdb::GroupedAggregateHashTable&,
                                     SelectedGroups&,
                                     const std::vector<duckdb::idx_t>&, size_t);

bool BoundedGroups::CanCountAhead(GroupsInBound& groups) {
  constexpr size_t kLeastGroups = STANDARD_VECTOR_SIZE / 4;
  if (!_finds_new_groups || _own || _keeps_all ||
      _counting == Counting::Alone || groups.CountOfRuns() < kLeastGroups) {
    return false;
  }
  _bound.sample->Add(groups.HashesOfRuns());
  return _bound.sample->HasAll();
}

size_t BoundedGroups::CountAhead(duckdb::GroupedAggregateHashTable& table,
                                 GroupsInBound& in_bound,
                                 duckdb::DataChunk& groups,
                                 duckdb::DataChunk& payload) {
  constexpr size_t kLeastRows = STANDARD_VECTOR_SIZE / 4;
  if (std::exchange(_may_start_alone, false) &&
      _counting == Counting::InRanges && !_keeps_all &&
      table.GetMaterializedCount() == 0 && !table.SkipsLookups() &&
      in_bound.CountOfRuns() >= kLeastRows &&
      SeesAllGroupsSoon(in_bound.HashesOfRuns())) {
    StartAlone();
  }
  if (!CanCountAhead(in_bound)) {
    return in_bound.Count();
  }
  const auto hashes = in_bound.HashesOfRuns();
  _hashes.assign(hashes.begin(), hashes.end());
  _batch.Reset();
  AddToBatch(in_bound.KeysOfRuns());
  _may_repeat = true;
  const auto counting = _counting;
  Count(GroupsOfBatch());
  StartsOver(table, counting);
  _is_counted = in_bound.Select(groups, payload) != 0;
  return in_bound.Count();
}

void BoundedGroups::TryAddPoints() {
  if (!_points_in_ranges.empty()) {
    _bound.rows_in_ranges.TryAdd(_points_in_ranges);
  }
  _counter.TryAddPoints();
}

void BoundedGroups::AddPoints() {
  _bound.rows_in_ranges.Add(_points_in_ranges);
  _counter.AddPoints();
}

void BoundedGroups::CountAlone(duckdb::GroupedAggregateHashTable& table,
                               size_t created) {
  constexpr size_t kLooseShare = 8;
  const size_t held = table.Count();
  if (held < _bound.limit) {
    return;
  }
  if (held < _bound.limit + created && _bound.limit >= STANDARD_VECTOR_SIZE &&
      held <= _bound.limit + _bound.limit / kLooseShare) {
    _last_key = FindLastKey(table);
    _knows_last_key = true;
    _bound.boundary.Update(duckdb::string_t{_last_key});
    return;
  }
  StartOwn(table);
}

void BoundedGroups::StartOwn(duckdb::GroupedAggregateHashTable& table) {
  _own.emplace(_allocator, _bound.keys_of_rows, TopNRows::Texts::Borrowed, 1,
               _own_rows);
  table.RenewRows();
  AddToOwn(table);
  table.ForgetNewRows();
}

void BoundedGroups::AddToOwn(duckdb::GroupedAggregateHashTable& table) {
  const size_t rows = table.NewRows().size();
  const size_t offered = std::exchange(_offered, 0);
  _passed_rows = 0;
  _own->Expect(rows);
  _own->CountDropped(offered - std::min(offered, rows));
  VisitKeys(table, [&](const duckdb::Vector& rows) {
    _gathered.data.back().Reference(rows);
    _own->Add(_gathered, _gathered);
  });
}

std::string BoundedGroups::FindLastKey(
  duckdb::GroupedAggregateHashTable& table) {
  std::string last;
  table.VisitRows([&](const duckdb::TupleDataCollection& groups,
                      duckdb::Vector& rows, size_t count) {
    GatherKeys(_bound, groups, rows, count, _gathered);
    _bound.keys.Fill(_gathered, _gathered, _keyed);
    last = std::max(last, _batch_keys.LastKey(_keyed));
  });
  return last;
}

void BoundedGroups::Sample(duckdb::GroupedAggregateHashTable& table,
                           size_t created) {
  if (_own || _bound.sample->HasAll()) {
    return;
  }
  _hashes.clear();
  for (const auto* const row : table.NewRows().last(created)) {
    _hashes.push_back(table.HashOf(row));
  }
  _bound.sample->Add(_hashes);
}

bool BoundedGroups::HasEnoughNewGroups(
  duckdb::GroupedAggregateHashTable& table) const {
  constexpr size_t kLeastWithoutDrops = STANDARD_VECTOR_SIZE / 2;
  constexpr size_t kPassedPerBatch = 128;
  const size_t rows = table.NewRows().size();
  if (table.Count() < _bound.limit) {
    return !_own && _bound.sample->HasAll() && rows >= _batch_rows;
  }
  const bool drops_rows = 4 * rows <= 3 * _offered;
  return rows >= _batch_rows &&
         (drops_rows || rows >= kLeastWithoutDrops ||
          _passed_rows >=
            std::max(kLeastWithoutDrops, kPassedPerBatch * _batch_rows));
}

void BoundedGroups::Tighten(duckdb::GroupedAggregateHashTable& table) {
  if (_keeps_all ||
      (_own && ++_requests <= TopNRows::RequestsPerCut(_bound.limit))) {
    return;
  }
  _requests = 0;
  if (table.Count() >= _bound.limit || (!_own && _bound.sample->HasAll())) {
    _uncounted_batches = 0;
    ReadNewGroups(table);
  }
  if (_own) {
    _own->Cut();
  }
}

void BoundedGroups::KeepAllGroups(duckdb::GroupedAggregateHashTable& table,
                                  bool keeps_all) {
  if (std::exchange(_keeps_all, keeps_all) == keeps_all) {
    return;
  }
  _own.reset();
  _knows_first_key = false;
  _knows_last_key = false;
  _offered = 0;
  _passed_rows = 0;
  if (keeps_all || _counting == Counting::Alone) {
    table.ForgetNewRows();
    return;
  }
  TakeRowsOf(table);
}

void BoundedGroups::TakeRowsOf(duckdb::GroupedAggregateHashTable& table) {
  if (_counting == Counting::Alone) {
    return;
  }
  table.RenewRows();
  Sample(table, table.NewRows().size());
}

void BoundedGroups::ReadNewGroups(duckdb::GroupedAggregateHashTable& table) {
  if (table.NewRows().empty()) {
    return;
  }
  if (const auto counting = _counting; counting != Counting::Alone) {
    CountNewGroups(table);
    if (StartsOver(table, counting)) {
      return;
    }
  }
  if (_own) {
    AddToOwn(table);
  }
  _offered = 0;
  _passed_rows = 0;
  table.ForgetNewRows();
}

bool BoundedGroups::StartsOver(duckdb::GroupedAggregateHashTable& table,
                               Counting before) {
  if (_counting == before || _groups_in_ranges == 0) {
    return false;
  }
  _own.reset();
  _offered = 0;
  _passed_rows = 0;
  table.RenewRows();
  return true;
}

void BoundedGroups::KnowOwnBest(duckdb::GroupedAggregateHashTable& table) {
  if (!_own && !_keeps_all && _counting != Counting::Alone &&
      !table.SkipsLookups() && table.Count() >= _bound.limit) {
    StartOwn(table);
    _own->Cut();
  }
}

void BoundedGroups::CountNewGroups(duckdb::GroupedAggregateHashTable& table) {
  if (_uncounted_batches != 0) {
    --_uncounted_batches;
    _knows_first_key = false;
    _knows_last_key = false;
    return;
  }
  Count(FindNewGroups(table));
}

template<typename Use>
void BoundedGroups::VisitKeys(duckdb::GroupedAggregateHashTable& table,
                              Use use) {
  const auto& groups = *table.GetPartitionedData().GetPartitions()[0];
  VisitVectors(table.NewRows(),
               [&](size_t, size_t count, duckdb::Vector& locations) {
                 GatherKeys(_bound, groups, locations, count, _gathered);
                 use(locations);
               });
}

BoundedGroups::NewGroups BoundedGroups::FindNewGroups(
  duckdb::GroupedAggregateHashTable& table) {
  const auto rows = table.NewRows();
  _may_repeat = table.MayRepeatNewRows();
  _hashes.resize(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    _hashes[i] = table.HashOf(rows[i]);
  }
  _batch.Reset();
  VisitKeys(table, [&](const duckdb::Vector&) { AddToBatch(_gathered); });
  return GroupsOfBatch();
}

void BoundedGroups::AddToBatch(const duckdb::DataChunk& keys) {
  _bound.keys.Fill(keys, keys, _keyed);
  _batch.Append(_keyed, duckdb::VectorAppendMode::ALLOW_RESIZE);
}

BoundedGroups::NewGroups BoundedGroups::GroupsOfBatch() {
  const auto first = _batch_keys.SelectFirst(_batch);
  const auto is_less = _batch_keys.Less();
  const auto ends = std::ranges::minmax(first, is_less);
  const auto before_last = std::partition(
    first.begin(), first.end(),
    [&](const ordering::WordRow& row) { return is_less(row, ends.max); });
  NewGroups groups{
    .rows = first,
    .rows_before_last_key = static_cast<size_t>(before_last - first.begin()),
    .first_key = _bound.keys.SortKeyOf(_batch, ends.min.row),
    .last_key = _bound.keys.SortKeyOf(_batch, ends.max.row),
  };
  NoteKeys(groups);
  return groups;
}

void BoundedGroups::Count(const NewGroups& groups) {
  if (groups.rows.size() == _bound.limit && !_may_repeat) {
    _bound.boundary.Update(duckdb::string_t{groups.last_key});
  }
  if (_counting == Counting::ByHash || !CountInRange(groups)) {
    CountByHash(groups.rows);
  }
}

size_t BoundedGroups::DistinctGroups(std::span<const ordering::WordRow> rows) {
  if (!_may_repeat) {
    return rows.size();
  }
  _seen.resize(DifferentKeys::SlotsFor(rows.size()));
  DifferentKeys groups{_seen};
  for (const auto& item : rows) {
    groups.Add(_hashes[item.row]);
  }
  return groups.Count();
}

bool BoundedGroups::CountInRange(const NewGroups& groups) {
  if (groups.rows_before_last_key == 0) {
    return false;
  }
  const size_t distinct =
    DistinctGroups(groups.rows.first(groups.rows_before_last_key));
  const auto answer = _bound.ranges.Take(groups.first_key, groups.last_key,
                                         _bound.boundary.Key().Newest());
  if (answer == KnownRanges::Answer::Overlaps) {
    _groups_outside += distinct;
    if (_groups_outside > _groups_in_ranges) {
      _counting = Counting::ByHash;
    }
  }
  if (answer != KnownRanges::Answer::Taken) {
    return false;
  }
  _groups_in_ranges += distinct;
  _points_in_ranges.push_back({groups.last_key, distinct});
  _bound.rows_in_ranges.TryAdd(_points_in_ranges);
  return true;
}

void BoundedGroups::CountByHash(std::span<ordering::WordRow> rows) {
  constexpr size_t kFewestSteps = 16;
  constexpr size_t kGrowth = 4;
  constexpr size_t kRowsPerNewGroup = 8;
  const size_t most = std::min(rows.size(), _counted_rows);
  const size_t widest = math::DivCeil64(rows.size(), kFewestSteps);
  _ranks.assign(1, 0);
  for (size_t end = 1; end != most; _ranks.push_back(end - 1)) {
    end = std::min(end + std::clamp<size_t>(end / kGrowth, 1, widest), most);
  }
  _batch_keys.Split(rows, _ranks);
  const auto bound = _bound.boundary.Key().Newest();
  _steps.clear();
  const auto key_of = [&](const ordering::WordRow& row) {
    return _bound.keys.SortKeyOf(_batch, row.row);
  };
  for (const size_t rank : _ranks) {
    auto last_key = key_of(rows[rank]);
    if (bound && *bound < last_key) {
      const size_t begin = _steps.empty() ? 0 : _steps.back().end;
      const auto step = rows.subspan(begin, rank + 1 - begin);
      last_key.clear();
      const auto beyond = std::partition(step.begin(), step.end(),
                                         [&](const ordering::WordRow& row) {
                                           auto key = key_of(row);
                                           const bool is_within = key <= *bound;
                                           if (is_within && last_key < key) {
                                             last_key = std::move(key);
                                           }
                                           return is_within;
                                         });
      if (beyond != step.begin()) {
        _steps.push_back({std::move(last_key),
                          begin + static_cast<size_t>(beyond - step.begin())});
      }
      break;
    }
    _steps.push_back({std::move(last_key), rank + 1});
  }
  _counted.resize(_steps.empty() ? 0 : _steps.back().end);
  for (size_t i = 0; i < _counted.size(); ++i) {
    _counted[i] = _hashes[rows[i].row];
  }
  const size_t found = _counter.Count(_counted, _steps);
  const bool are_few_new = kRowsPerNewGroup * found < _counted.size();
  _uncounted_batches =
    are_few_new ? std::min(_next_uncounted, _most_uncounted) : 0;
  _next_uncounted = std::max<size_t>(2 * _uncounted_batches, 1);
}

void BoundedGroups::NoteKeys(const NewGroups& groups) {
  if (_first_key.empty() || groups.first_key < _first_key) {
    _first_key = groups.first_key;
  }
  if (_last_key < groups.last_key) {
    _last_key = groups.last_key;
  }
  _knows_last_key &= groups.rows.size() == _batch.size();
}

void BoundedGroups::ForgetTable(duckdb::GroupedAggregateHashTable& table) {
  if (_counting == Counting::Alone) {
    _own.reset();
    StartCounting(Counting::ByHash);
  }
  ReadNewGroups(table);
}

std::string BoundedGroups::Finish(duckdb::GroupedAggregateHashTable& table) {
  if (_own && table.Count() >= _bound.limit) {
    ReadNewGroups(table);
  }
  AddPoints();
  if (_own) {
    return {};
  }
  if (!_bound.boundary.Key().HasValue()) {
    return {};
  }
  if (!_knows_first_key) {
    return {};
  }
  if (!table.NewRows().empty()) {
    FindNewGroups(table);
    table.ForgetNewRows();
  }
  return std::move(_first_key);
}

std::vector<duckdb::data_ptr_t> BoundedGroups::RowsOf(
  duckdb::GroupedAggregateHashTable& table) {
  const bool are_inside = !_own && _knows_last_key && table.NewRows().empty() &&
                          _bound.Contains(_last_key);
  return are_inside ? table.AllRows() : _filter.RowsOf(table);
}

double BoundedGroups::KeptPart(duckdb::GroupedAggregateHashTable& table) {
  if (!_own) {
    return _filter.KeptPart(table);
  }
  _own->Cut();
  return static_cast<double>(_own->Best().size()) /
         static_cast<double>(table.Count());
}

std::vector<duckdb::data_ptr_t> BoundedGroups::BestRows(
  duckdb::GroupedAggregateHashTable& table) {
  if (!_own || table.SkipsLookups() || !table.NewRows().empty()) {
    return RowsOf(table);
  }
  _own->Cut();
  _own->PublishCut();
  const auto* const rows =
    FlatVector::GetData<duckdb::data_ptr_t>(_own->Rows().data.back());
  const auto oldest = table.OldestRows();
  _own->PutFirst([&](const ordering::WordRow& item) {
    return std::bit_cast<uintptr_t>(rows[item.row]) -
             std::bit_cast<uintptr_t>(oldest.data()) <
           oldest.size();
  });
  std::vector<duckdb::data_ptr_t> best;
  best.reserve(_own->Best().size());
  for (const auto& item : _own->Best()) {
    best.push_back(rows[item.row]);
  }
  return best;
}

std::vector<duckdb::data_ptr_t> BoundedGroups::RowsInBound(
  duckdb::GroupedAggregateHashTable& table) {
  auto rows = BestRows(table);
  if (_own && !_own->AreBestIn(_bound.boundary)) {
    _filter.Keep(*table.GetPartitionedData().GetPartitions()[0], rows);
  }
  return rows;
}

void BoundedGroups::MovedTo(duckdb::GroupedAggregateHashTable& table) {
  if (_own) {
    StartOwn(table);
  }
}

GrowingSteps::GrowingSteps(size_t most, size_t threads)
  : _rows{std::clamp<size_t>(most / threads,
                             std::clamp<size_t>(most, 1, kSharedStep),
                             STANDARD_VECTOR_SIZE)} {}

duckdb::DataChunk& ChunkPart::Of(duckdb::DataChunk& chunk, size_t begin,
                                 size_t end) {
  if (end - begin == chunk.size()) {
    return chunk;
  }
  if (_part.ColumnCount() == 0) {
    _part.InitializeEmpty(chunk.GetTypes());
  }
  _part.Slice(chunk, begin, end);
  return _part;
}

FirstGroups::FirstGroups(SharedGroups& first, size_t threads,
                         size_t expected_rows)
  : _first{first},
    _threads{threads},
    _expected_rows{expected_rows},
    _least_new_part{expected_rows == 0 ? 0
                                       : RowsPerKeptGroup(threads) *
                                           static_cast<double>(first.Most()) /
                                           static_cast<double>(expected_rows)},
    _steps{first.Most(), threads} {
  constexpr double kNoticedPart = 1.0 / 16;
  if (_least_new_part <= kNoticedPart) {
    Start(Phase::Shares);
  }
}

void FirstGroups::Start(Phase phase) {
  constexpr size_t kShortestRest = 4 * STANDARD_VECTOR_SIZE;
  constexpr size_t kLongestRest = 256 * STANDARD_VECTOR_SIZE;
  if (phase == Phase::Shares) {
    _first.Prepare();
    _shared_before = _first.Size();
  } else if (phase == Phase::Rests) {
    _rest_rows = std::clamp(2 * _rest_rows, kShortestRest, kLongestRest);
  }
  _phase = phase;
  _phase_began = _offered;
  _created = 0;
}

void FirstGroups::ShareRowsOf(duckdb::GroupedAggregateHashTable& table) {
  _offered = table.GetSinkCount();
  Start(Phase::Shares);
  table.RenewRows();
  ShareNewGroups(table, _first);
}

void FirstGroups::Look(size_t created) {
  constexpr size_t kRowsPerLook = STANDARD_VECTOR_SIZE / 2;
  const size_t rows = _offered - _phase_began;
  if (_phase_began == 0) {
    _phase_began = _offered >= kRowsPerLook ? _offered : 0;
    return;
  }
  _created += created;
  if (rows >= kRowsPerLook) {
    const bool pays = static_cast<double>(_created) >=
                      _least_new_part * static_cast<double>(rows);
    Start(pays ? Phase::Shares : Phase::Rests);
  }
}

bool FirstGroups::StillPays() {
  constexpr double kDoubt = 8;
  const size_t offered = _threads * (_offered - _phase_began);
  const size_t shared = _first.Size();
  const auto growth =
    static_cast<double>(shared - _shared_before) / static_cast<double>(offered);
  _phase_began = _offered;
  _shared_before = shared;
  return shared >= _first.Most() ||
         kDoubt * growth * static_cast<double>(_expected_rows) >=
           static_cast<double>(_first.Most() - shared);
}

bool FirstGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                        const std::vector<duckdb::idx_t>& filter) {
  constexpr size_t kRowsPerShare = 4 * STANDARD_VECTOR_SIZE;
  const size_t count = groups.size();
  if (_phase != Phase::Shares && _first.IsFinal()) {
    Start(Phase::Shares);
  }
  const size_t rows = _offered - _phase_began;
  if (_phase == Phase::Shares && _expected_rows != 0 && rows >= kRowsPerShare &&
      !StillPays()) {
    Start(Phase::Rests);
  } else if (_phase == Phase::Rests && rows >= _rest_rows) {
    Start(Phase::Looks);
  }
  _offered += count;
  if (_phase != Phase::Shares) {
    table.KeepNewRows(false);
    table.ForgetNewRows();
    const size_t created = table.AddChunk(groups, payload, filter);
    if (_phase == Phase::Looks) {
      Look(created);
    }
    return true;
  }
  const size_t begin = _steps.Add(
    count, [&] { return !_first.IsFinal(); },
    [&](size_t begin, size_t end) {
      return AddAndShare(table, _groups.Of(groups, begin, end),
                         _payload.Of(payload, begin, end), filter, _first);
    });
  if (begin == count) {
    return true;
  }
  return AddKnown(table, _groups.Of(groups, begin, count),
                  _payload.Of(payload, begin, count), filter) ||
         begin != 0;
}

bool FirstGroups::AddKnown(duckdb::GroupedAggregateHashTable& table,
                           duckdb::DataChunk& groups,
                           duckdb::DataChunk& payload,
                           const std::vector<duckdb::idx_t>& filter) {
  constexpr size_t kChunksPerCheck = 16;
  constexpr size_t kRowsPerUpdate = 16;
  constexpr size_t kUpdatesPerCheck = 2;
  constexpr size_t kUpdatesPerLookup = 6;
  constexpr size_t kFewThreads = 2;
  table.KeepNewRows(false);
  if (_unchecked_chunks != 0) {
    --_unchecked_chunks;
    table.AddChunk(groups, payload, filter);
    return true;
  }
  _runs.Hash(groups, payload, _hashes);
  _hashes.Flatten();
  const size_t known = _first.SelectKnown(
    {FlatVector::GetData<duckdb::hash_t>(_hashes), _runs.count}, _sel);
  if (known == 0) {
    return false;
  }
  _selected.TakeRuns(groups, payload, _runs, _hashes, _sel, known);
  const size_t rows = groups.size();
  const size_t dropped = rows - _selected.Count();
  const size_t updates = table.GetLayout().GetAggregates().size();
  const bool drops_little =
    (kUpdatesPerLookup + updates) * dropped < kUpdatesPerCheck * rows;
  const bool has_room =
    _threads <= kFewThreads && table.Count() <= _first.Most() + SpareGroups();
  if (kRowsPerUpdate * (1 + updates) * dropped < rows ||
      (drops_little && has_room)) {
    _unchecked_chunks = kChunksPerCheck - 1;
  }
  _selected.AddTo(table, filter);
  return true;
}

size_t FirstGroups::SpareGroups() const {
  constexpr size_t kLimitPerSpare = 4;
  constexpr size_t kRowsPerSpare = 32;
  const size_t most = _first.Most() / kLimitPerSpare;
  return std::min(most, most / _threads + _offered / kRowsPerSpare);
}

FoundGroups::FoundGroups(CountedGroups& found, size_t threads)
  : _found{found}, _steps{found.Most(), threads} {
  found.Prepare();
}

void FoundGroups::AddTo(duckdb::GroupedAggregateHashTable& table,
                        duckdb::DataChunk& groups) {
  _steps.Add(
    groups.size(), [&] { return _found.IsOpen(); },
    [&](size_t begin, size_t end) {
      const size_t added = AddAndShare(table, _groups.Of(groups, begin, end),
                                       _no_payload, _no_filter, _found);
      if (!table.SkipsLookups() && table.Count() >= _found.Most()) {
        _found.Close();
      }
      return added;
    });
}

}  // namespace irs
