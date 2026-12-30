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

#include <absl/base/optimization.h>
#include <absl/base/thread_annotations.h>
#include <absl/container/btree_map.h>
#include <absl/synchronization/mutex.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/parallel/shared_steps.hpp"
#include "iresearch/types/hash.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/distinct_estimate.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sync/lazy.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/selection.hpp"
#include "server/execution/aggregate/hashtable.hpp"
#include "server/execution/collection/tuple_data_collection.hpp"
#include "server/execution/sort/key_boundary.hpp"
#include "server/execution/sort/keyed_rows.hpp"
#include "server/execution/sort/known_rows.hpp"
#include "server/execution/sort/top_n_rows.hpp"
#include "server/planner/operator/group_limit.hpp"

namespace irs {

class SlotLimit {
 public:
  struct Key {
    size_t shift;
    size_t bits;
    duckdb::Value least;
    duckdb::OrderModifiers order;
  };

  SlotLimit(size_t slots, size_t limit, Key key,
            std::shared_ptr<duckdb::DynamicFilterData> filter);
  ~SlotLimit();

  void Add(std::span<const duckdb::sel_t> slots);
  void Tighten();
  bool Reaches(size_t slot) const {
    return RankOf(slot) <= _last.load(std::memory_order_relaxed);
  }

 private:
  static constexpr size_t kWordBits = 64;
  static constexpr size_t kRanksPerBlock = 256;

  bool NullsFirst() const {
    return _key.order.null_type == duckdb::OrderByNullType::NULLS_FIRST;
  }
  bool Falls() const {
    return _key.order.order_type == duckdb::OrderType::DESCENDING;
  }
  size_t RankOf(size_t slot) const;
  size_t KeyAt(size_t rank) const;
  duckdb::Value ValueOf(size_t key) const;

  uint64_t Word(size_t slot) const {
    return _found[slot / kWordBits].load(std::memory_order_relaxed);
  }
  bool IsFound(size_t slot) const {
    return (Word(slot) >> (slot % kWordBits)) & 1;
  }

  const size_t _limit;
  const Key _key;
  const size_t _values;
  const std::shared_ptr<duckdb::DynamicFilterData> _filter;
  const TrackedArray<std::atomic<uint64_t>> _found;
  const TrackedArray<std::atomic<uint32_t>> _groups_at;
  const TrackedArray<std::atomic<uint32_t>> _groups_in_block;
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _last;
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _groups{0};
  std::atomic<size_t> _groups_at_next_look;
  std::atomic<bool> _is_looking{false};
};

KeyedRows PointersByKeys(std::span<const duckdb::LogicalType> key_types,
                         std::span<const duckdb::OrderModifiers> modifiers);
TrackedVector<duckdb::data_ptr_t> SortedPointers(const KeyedRows& columns,
                                                 TopNRows& top);

class LimitedGroups {
 public:
  enum class Answer : uint8_t {
    Added,
    Known,
    Refused,
  };

  explicit LimitedGroups(size_t most) : _most{most} {}

  size_t Most() const { return _most; }
  size_t Size() const { return _state.load() % kAdder; }
  bool IsOpen() const { return Size() < _most; }
  bool IsFinal() const {
    const uint64_t state = _state.load();
    return state >= _most && state < kAdder;
  }

  bool StartAdding() {
    if (!IsOpen()) {
      return false;
    }
    if (_state.fetch_add(kAdder) % kAdder < _most) {
      return true;
    }
    StopAdding(0);
    return false;
  }
  void StopAdding(size_t added) { _state.fetch_add(added - kAdder); }
  void Count(size_t added) {
    if (added != 0) {
      _state.fetch_add(added);
    }
  }
  void Close() { Count(_most); }

 private:
  static constexpr uint64_t kAdder = uint64_t{1} << 48;

  const size_t _most;
  ABSL_CACHELINE_ALIGNED std::atomic<uint64_t> _state{0};
};

template<typename T>
class SharedSlots {
 public:
  using Slot = std::atomic<T>;

  SharedSlots(duckdb::Allocator& allocator, size_t least_slots)
    : _mask{std::bit_ceil(least_slots) - 1},
      _data{allocator.TryAllocateHuge((_mask + 1) * sizeof(Slot))},
      _slots{reinterpret_cast<Slot*>(_data.get())} {}

  Slot& At(size_t i) const { return _slots[i & _mask]; }

  void ClearTogether() {
    _steps.Run(0, ClearedUnits(), [&](size_t unit) { Clear(unit); });
  }
  bool HelpClear() {
    return _steps.Help(0, ClearedUnits(), [&](size_t unit) { Clear(unit); });
  }
  size_t Bytes() const { return (_mask + 1) * sizeof(Slot); }

 private:
  static constexpr size_t kHugePage = size_t{1} << 21;

  size_t UnitBytes() const {
    return Bytes() < 4 * kHugePage ? size_t{1} << 17 : kHugePage;
  }
  size_t BytesBefore() const {
    return reinterpret_cast<uintptr_t>(_slots) % UnitBytes();
  }
  size_t ClearedUnits() const {
    return math::DivCeil64(BytesBefore() + Bytes(), UnitBytes());
  }
  void Clear(size_t unit) {
    const size_t before = BytesBefore();
    const auto slot_at = [&](size_t bytes) {
      return _slots + (std::clamp(bytes, before, before + Bytes()) - before) /
                        sizeof(Slot);
    };
    std::uninitialized_value_construct(slot_at(unit * UnitBytes()),
                                       slot_at((unit + 1) * UnitBytes()));
  }

  ABSL_CACHELINE_ALIGNED const size_t _mask;
  duckdb::AllocatedData _data;
  Slot* const _slots;
  duckdb::SharedSteps _steps{1};
};

class CountedGroups : public LimitedGroups {
 public:
  CountedGroups(duckdb::Allocator& allocator, size_t most);

  void Prepare() { _words.ClearTogether(); }
  void Expect(duckdb::hash_t hash) const {
    __builtin_prefetch(&_words.At(hash >> 6));
  }
  void ExpectNew(duckdb::hash_t hash) const {
    __builtin_prefetch(&_words.At(hash >> 6), 1);
  }
  bool Knows(duckdb::hash_t hash) const;
  Answer Add(duckdb::hash_t hash, bool is_open);

 private:
  SharedSlots<uint64_t> _words;
};

class SharedGroups : public LimitedGroups {
 public:
  SharedGroups(duckdb::Allocator& allocator, size_t most, size_t threads);

  static size_t MostGroups(size_t most, size_t threads);
  static double PartOfLookupsMissed(size_t most, size_t threads);

  void Prepare() { _tags.ClearTogether(); }
  bool HelpPrepare() { return _tags.HelpClear(); }
  void Expect(duckdb::hash_t hash) const {
    __builtin_prefetch(&_tags.At(hash));
  }
  void ExpectNew(duckdb::hash_t hash) const {
    __builtin_prefetch(&_tags.At(hash), 1);
  }
  bool Knows(duckdb::hash_t hash) const;
  Answer Add(duckdb::hash_t hash, bool is_open);
  size_t SelectKnown(std::span<const duckdb::hash_t> hashes,
                     duckdb::SelectionVector& sel) const;

 private:
  static constexpr uint16_t kFree = 0;
  static constexpr uint16_t kRefused = 2;

  static uint16_t TagOf(duckdb::hash_t hash) {
    return static_cast<uint16_t>((hash >> 48) | 1);
  }
  static bool IsGroup(uint16_t held) { return (held & 1) != 0; }
  static size_t SlotsFor(size_t most, size_t threads);

  SharedSlots<uint16_t> _tags;
};

class CountingRound {
 public:
  CountingRound(duckdb::Allocator& allocator, size_t limit,
                duckdb::SortKeyBoundary& boundary);

  void Prepare() { _few.Prepare(); }
  bool IsFull() const { return _is_full.load(std::memory_order_relaxed); }
  void MarkNew(std::span<const duckdb::hash_t> hashes,
               std::span<uint8_t> is_new, TrackedVector<size_t>& refused);
  void TryAdd(TrackedVector<KnownRows::Point>& points) { _rows.TryAdd(points); }
  void Add(TrackedVector<KnownRows::Point>& points) { _rows.Add(points); }

 private:
  duckdb::Allocator& _allocator;
  CountedGroups _few;
  Lazy<std::unique_ptr<CountedGroups>> _more;
  std::atomic<bool> _is_full{false};
  KnownRows _rows;
};

class KnownGroups {
 public:
  using Round = std::shared_ptr<CountingRound>;

  KnownGroups(duckdb::Allocator& allocator, size_t limit,
              duckdb::SortKeyBoundary& boundary)
    : _allocator{allocator}, _limit{limit}, _boundary{boundary} {}

  Round RoundAfter(const Round& last);
  void Reset();

 private:
  duckdb::Allocator& _allocator;
  const size_t _limit;
  duckdb::SortKeyBoundary& _boundary;
  absl::Mutex _mutex;
  Round _newest ABSL_GUARDED_BY(_mutex);
};

class GroupCounter {
 public:
  struct Step {
    std::string last_key;
    size_t end;
  };

  explicit GroupCounter(KnownGroups& known) : _known{known} {}

  size_t Count(std::span<const duckdb::hash_t> hashes,
               std::span<const Step> steps);
  void TryAddPoints() {
    if (!_points.empty()) {
      _round->TryAdd(_points);
    }
  }
  void AddPoints() {
    if (!_points.empty()) {
      _round->Add(_points);
    }
  }

 private:
  KnownGroups& _known;
  KnownGroups::Round _round;
  ScratchVector<uint8_t> _is_new;
  TrackedVector<size_t> _refused;
  TrackedVector<KnownRows::Point> _points;
};

class GroupSample {
 public:
  GroupSample(duckdb::Allocator& allocator, size_t groups);

  void Add(std::span<const duckdb::hash_t> hashes);
  bool HasAll() const { return _found.Size() >= _wanted; }

 private:
  const size_t _step;
  const size_t _wanted;
  CountedGroups _found;
};

class KnownRanges {
 public:
  bool Take(const std::string& first, const std::string& end,
            const std::optional<std::string>& bound);
  void Reset();

 private:
  absl::Mutex _mutex;
  absl::btree_map<std::string, std::string, std::less<>,
                  TrackedAllocator<std::pair<const std::string, std::string>>>
    _first_by_end ABSL_GUARDED_BY(_mutex);
};

class GroupBound {
 public:
  GroupBound(duckdb::Allocator& allocator,
             std::span<const duckdb::LogicalType> group_types,
             const duckdb::GroupLimit& group_limit);

  bool Contains(const std::string& key) const;
  void Reset();

  bool KnowsFirstHash() const {
    return _first_hash.load(std::memory_order_relaxed) != kUnknown;
  }
  duckdb::hash_t FirstHash() const {
    SDB_ASSERT(KnowsFirstHash());
    return _first_hash.load(std::memory_order_relaxed);
  }
  void ChooseFirstHash(std::span<const duckdb::hash_t> hashes);

  const bool is_by_hash;
  const std::vector<duckdb::column_t> columns;
  const size_t limit;
  const KeyedRows keys;
  const KeyedRows keys_of_rows;
  duckdb::SortKeyBoundary boundary;
  KnownRanges ranges;
  KnownRows rows_in_ranges;
  KnownGroups known_groups;
  std::unique_ptr<GroupSample> sample;

 private:
  static constexpr duckdb::hash_t kUnknown = 1;

  duckdb::Allocator& _allocator;
  std::atomic<duckdb::hash_t> _first_hash{kUnknown};
};

class GroupBoundFilter {
 public:
  GroupBoundFilter(duckdb::Allocator& allocator, const GroupBound& bound);

  size_t Select(duckdb::DataChunk& keys, duckdb::SelectionVector& sel);
  size_t Select(const duckdb::TupleDataCollection& groups, duckdb::Vector& rows,
                size_t count, duckdb::SelectionVector& sel);
  void Keep(const duckdb::TupleDataCollection& groups,
            TrackedVector<duckdb::data_ptr_t>& rows);
  double KeptPart(const duckdb::TupleDataCollection& groups,
                  TrackedVector<duckdb::data_ptr_t> sample);
  double KeptPart(const duckdb::GroupedAggregateHashTable& table);
  TrackedVector<duckdb::data_ptr_t> RowsOf(
    duckdb::GroupedAggregateHashTable& table);

 private:
  duckdb::Allocator& _allocator;
  const GroupBound& _bound;
  duckdb::SortKeyBoundaryFilter _filter;
  duckdb::DataChunk _gathered;
};

bool ComeInOrder(duckdb::Allocator& allocator, const GroupBound& bound,
                 duckdb::GroupedAggregateHashTable& table);

struct LimitedInput {
  size_t threads;
  bool threads_share_cores;
  bool threads_share_caches;
  bool is_partitioned;
  bool in_key_order;
  bool has_bound;
  size_t row_bytes;
  double rare_part;
  double rows_per_group;
  double part_of_groups;
  double part_of_frequent_within_bound;
  double part_of_lookups_missed;
  double saved_work;
};

enum class GroupLimiter : uint8_t {
  Bound,
  FirstGroups,
  None,
};

GroupLimiter CheapestLimiter(const LimitedInput& input);

class RowSample {
 public:
  RowSample(double input_rows, size_t threads);

  void Add(std::span<const duckdb::hash_t> hashes, size_t rows);
  bool KnowsEnough() const;
  bool LooksEven() const;
  bool IsFrequent(duckdb::hash_t hash) const;
  double RarePart() const;
  double RowsPerRareGroup(double deviations = 0) const;

 private:
  using Slot = std::atomic<uint16_t>;

  static constexpr size_t kLeast = 2 * STANDARD_VECTOR_SIZE;
  static constexpr uint16_t kRepeats = 3;
  static constexpr size_t kMostCounted = kRepeats + 1;
  static constexpr size_t kOften = 3;

  struct Groups {
    std::array<size_t, kMostCounted> seen;

    size_t Once() const { return seen[0]; }
    size_t Twice() const { return seen[1]; }
    size_t Thrice() const { return seen[2]; }
    size_t RareGroups() const { return Once() + Twice(); }
    size_t RareRows() const { return Once() + 2 * Twice(); }
  };

  static uint16_t TagOf(duckdb::hash_t hash) {
    const auto tag = static_cast<uint16_t>(hash & ~duckdb::hash_t{kRepeats});
    return std::max<uint16_t>(tag, kRepeats + 1);
  }
  static size_t TimesSeen(uint16_t held) {
    return held == 0 ? 0 : (held & kRepeats) + size_t{1};
  }

  template<typename Use>
  void Find(duckdb::hash_t hash, const Use& use) const;
  Groups Seen() const;

  const double _input_rows;
  const size_t _wanted;
  const size_t _most_of_chunk;
  const size_t _mask;
  mutable TrackedVector<Slot> _slots;
  ABSL_CACHELINE_ALIGNED std::atomic<size_t> _sampled{0};
  std::atomic<size_t> _rows{0};
  std::array<std::atomic<int64_t>, kMostCounted> _groups{};
};

TrackedVector<duckdb::data_ptr_t> FirstRows(
  duckdb::ClientContext& context, const GroupBound& bound,
  const duckdb::TupleDataCollection& groups,
  std::span<duckdb::data_ptr_t> rows);

class SelectedGroups {
 public:
  void Take(duckdb::DataChunk& groups, duckdb::DataChunk& payload,
            const duckdb::SelectionVector& sel, size_t count);
  void Take(duckdb::DataChunk& groups, duckdb::Vector& hashes,
            duckdb::DataChunk& payload, const duckdb::SelectionVector& sel,
            size_t count);
  void TakeRuns(duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                duckdb::GroupRuns& runs, duckdb::Vector& hashes,
                const duckdb::SelectionVector& sel, size_t count);
  void TakeRuns(SelectedGroups& from, const duckdb::SelectionVector& sel,
                size_t count) {
    TakeRuns(*from._taken_groups, *from._taken_payload, *from._taken_runs,
             *from._taken_hashes, sel, count);
  }
  void AppendTo(duckdb::DataChunk& groups, duckdb::DataChunk& payload) const;
  std::span<const duckdb::hash_t> HashesOfRuns();
  duckdb::DataChunk& GroupsOfRuns();
  size_t Count() const { return _taken_groups->size(); }
  size_t CountOfRuns() const {
    return !_taken_hashes ? Count() : _taken_runs->count;
  }
  size_t AddTo(duckdb::GroupedAggregateHashTable& table,
               const std::vector<duckdb::idx_t>& filter);

 private:
  void Hash();
  void Slice(duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const duckdb::SelectionVector& sel, size_t count);
  void TakeHashes(const duckdb::Vector& hashes,
                  const duckdb::SelectionVector& sel, size_t count);

  duckdb::DataChunk* _taken_groups = nullptr;
  duckdb::DataChunk* _taken_payload = nullptr;
  duckdb::GroupRuns* _taken_runs = nullptr;
  duckdb::Vector* _taken_hashes = nullptr;
  duckdb::DataChunk _groups;
  duckdb::DataChunk _payload;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  duckdb::Vector _selected_hashes{duckdb::LogicalType::HASH};
  duckdb::GroupRuns _runs;
  duckdb::SelectionVector _rows;
  duckdb::SelectionVector _first_rows;
};

class FrequentGroups {
 public:
  FrequentGroups() { _hashes[0] = kNoneInFirstSlot; }

  void Find(std::span<const duckdb::hash_t> hashes);
  bool Has(duckdb::hash_t hash) const { return _hashes[SlotOf(hash)] == hash; }

 private:
  static constexpr size_t kSlotBits = 8;
  static constexpr size_t kSlots = size_t{1} << kSlotBits;
  static constexpr duckdb::hash_t kNoneInFirstSlot = ~duckdb::hash_t{0};

  static size_t SlotOf(duckdb::hash_t hash) { return hash >> (64 - kSlotBits); }

  std::array<duckdb::hash_t, kSlots> _hashes{};
};

class GroupsInBound {
 public:
  static constexpr size_t kMostParts = 64;

  GroupsInBound(duckdb::Allocator& allocator, GroupBound& bound);

  size_t Select(duckdb::DataChunk& groups, duckdb::DataChunk& payload);
  size_t Count() const { return _count; }
  size_t CountOfRuns() const { return _selected.CountOfRuns(); }
  std::span<const duckdb::hash_t> HashesOfRuns() {
    return _selected.HashesOfRuns();
  }
  duckdb::DataChunk& KeysOfRuns();
  double PartOfFrequentWithin(const RowSample& sample, double part_of_groups);
  size_t AddTo(duckdb::GroupedAggregateHashTable& table,
               const std::vector<duckdb::idx_t>& filter);
  void AppendTo(duckdb::DataChunk& groups, duckdb::DataChunk& payload) const {
    _selected.AppendTo(groups, payload);
  }

  void FindFrequent() { _frequent.Find(_selected.HashesOfRuns()); }
  void SplitByHash(size_t radix_bits);
  bool HasPart(size_t part) const { return _parts[part] != _parts[part + 1]; }
  bool HasFrequent() const { return HasPart(_rare_parts); }
  SelectedGroups& TakePart(size_t part) { return TakeParts(part, part + 1); }
  SelectedGroups& TakeRare() { return TakeParts(0, _rare_parts); }
  SelectedGroups& TakeFrequent() { return TakePart(_rare_parts); }

 private:
  SelectedGroups& TakeParts(size_t begin, size_t end);
  void ReadKeys(duckdb::DataChunk& groups);
  size_t Narrow(size_t count);

  duckdb::Allocator& _allocator;
  GroupBound& _bound;
  GroupBoundFilter _filter;
  BatchKeys _batch_keys;
  bool _narrows = true;
  size_t _count = 0;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  duckdb::Vector _distances{duckdb::LogicalType::HASH};
  duckdb::DataChunk _keys;
  duckdb::DataChunk _keyed;
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;
  FrequentGroups _frequent;
  size_t _rare_parts = 0;
  std::array<uint16_t, kMostParts + 2> _parts;
  duckdb::SelectionVector _runs_by_part{STANDARD_VECTOR_SIZE};
  SelectedGroups _part;
};

class BoundedGroups {
 public:
  BoundedGroups(duckdb::Allocator& allocator, GroupBound& bound, size_t threads,
                size_t parts = 1);

  void AddTo(duckdb::GroupedAggregateHashTable& table, GroupsInBound& groups,
             const std::vector<duckdb::idx_t>& filter) {
    AddTo(table, groups, filter, groups.Count());
  }
  template<typename Groups>
  size_t AddTo(duckdb::GroupedAggregateHashTable& table, Groups& groups,
               const std::vector<duckdb::idx_t>& filter, size_t rows_in_bound);
  size_t CountAhead(duckdb::GroupedAggregateHashTable& table,
                    GroupsInBound& in_bound, duckdb::DataChunk& groups,
                    duckdb::DataChunk& payload);
  void Tighten(duckdb::GroupedAggregateHashTable& table);
  void ReadNewGroups(duckdb::GroupedAggregateHashTable& table);
  void KnowOwnBest(duckdb::GroupedAggregateHashTable& table);
  void KeepAllGroups(duckdb::GroupedAggregateHashTable& table, bool keeps_all);
  void TakeRowsOf(duckdb::GroupedAggregateHashTable& table);
  void AddPoints();
  void ForgetTable(duckdb::GroupedAggregateHashTable& table);
  std::string Finish(duckdb::GroupedAggregateHashTable& table);
  double KeptPart(duckdb::GroupedAggregateHashTable& table);
  TrackedVector<duckdb::data_ptr_t> RowsInBound(
    duckdb::GroupedAggregateHashTable& table);
  TrackedVector<duckdb::data_ptr_t> BestRows(
    duckdb::GroupedAggregateHashTable& table);
  void MovedTo(duckdb::GroupedAggregateHashTable& table);
  size_t AllocatedBytes() const { return _own ? _own->AllocatedBytes() : 0; }

 private:
  enum class Counting : uint8_t {
    InRanges,
    ByHash,
    Alone,
  };

  struct NewGroups {
    std::span<ordering::WordRow> rows;
    size_t rows_before_last_key;
    std::string first_key;
    std::string last_key;
  };

  void StartCounting(Counting counting);
  void StartAlone();
  void TryAddPoints();
  void CountNewGroups(duckdb::GroupedAggregateHashTable& table);
  void StartOwn(duckdb::GroupedAggregateHashTable& table);
  void AddToOwn(duckdb::GroupedAggregateHashTable& table);
  void CountAlone(duckdb::GroupedAggregateHashTable& table, size_t created);
  std::string FindLastKey(duckdb::GroupedAggregateHashTable& table);
  TrackedVector<duckdb::data_ptr_t> RowsOf(
    duckdb::GroupedAggregateHashTable& table);
  void Sample(duckdb::GroupedAggregateHashTable& table, size_t created);
  bool HasEnoughNewGroups(duckdb::GroupedAggregateHashTable& table) const;
  template<typename Use>
  void VisitKeys(duckdb::GroupedAggregateHashTable& table, Use use);
  NewGroups FindNewGroups(duckdb::GroupedAggregateHashTable& table);
  bool CanCountAhead(GroupsInBound& groups);
  void AddToBatch(const duckdb::DataChunk& keys);
  NewGroups GroupsOfBatch();
  void Count(const NewGroups& groups);
  bool StartsOver(duckdb::GroupedAggregateHashTable& table, Counting before);
  size_t DistinctGroups(std::span<const ordering::WordRow> rows);
  bool CountInRange(const NewGroups& groups);
  void CountByHash(std::span<ordering::WordRow> rows);
  void NoteKeys(const NewGroups& groups);

  duckdb::Allocator& _allocator;
  GroupBound& _bound;
  KnownRows _own_rows;
  std::optional<TopNRows> _own;
  Counting _counting = Counting::InRanges;
  bool _keeps_all = false;
  bool _finds_new_groups = true;
  bool _is_counted = false;
  size_t _groups_in_ranges = 0;
  size_t _groups_outside = 0;
  GroupCounter _counter;
  GroupBoundFilter _filter;

  bool _may_repeat = false;
  size_t _requests = 0;
  size_t _uncounted_batches = 0;
  size_t _next_uncounted = 1;
  bool _may_start_alone;
  const size_t _most_uncounted;
  size_t _offered = 0;
  const size_t _batch_rows;
  const size_t _counted_rows;
  duckdb::DataChunk _gathered;
  duckdb::DataChunk _keyed;
  duckdb::DataChunk _batch;
  ScratchVector<duckdb::hash_t> _hashes;
  ScratchVector<duckdb::hash_t> _counted;
  TrackedVector<GroupCounter::Step> _steps{_allocator};
  TrackedVector<size_t> _ranks{_allocator};
  DifferentKeys _seen;
  BatchKeys _batch_keys;
  TrackedVector<KnownRows::Point> _points_in_ranges{_allocator};
  std::string _first_key;
  std::string _last_key;
  bool _knows_first_key = true;
  bool _knows_last_key = true;
};

class GrowingSteps {
 public:
  GrowingSteps(size_t most, size_t threads);

  template<typename IsOpen, typename AddRows>
  size_t Add(size_t count, const IsOpen& is_open, const AddRows& add_rows) {
    size_t begin = 0;
    while (begin < count && is_open()) {
      const size_t end = std::min(begin + _rows, count);
      const size_t added = add_rows(begin, end);
      if (4 * added < end - begin) {
        _rows = std::min<size_t>(2 * _rows, STANDARD_VECTOR_SIZE);
      }
      begin = end;
    }
    return begin;
  }

 private:
  size_t _rows;
};

class ChunkPart {
 public:
  duckdb::DataChunk& Of(duckdb::DataChunk& chunk, size_t begin, size_t end);

 private:
  duckdb::DataChunk _part;
};

class FirstGroups {
 public:
  FirstGroups(SharedGroups& first, size_t threads, size_t expected_rows);

  bool AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups, duckdb::DataChunk& payload,
             const std::vector<duckdb::idx_t>& filter);
  void ShareRowsOf(duckdb::GroupedAggregateHashTable& table);
  size_t OfferedRows() const { return _offered; }
  bool Shares() const { return _phase == Phase::Shares; }

 private:
  enum class Phase : uint8_t {
    Looks,
    Shares,
    Rests,
  };

  void Start(Phase phase);
  void Look(size_t created);
  bool StillPays();
  bool AddKnown(duckdb::GroupedAggregateHashTable& table,
                duckdb::DataChunk& groups, duckdb::DataChunk& payload,
                const std::vector<duckdb::idx_t>& filter);
  size_t SpareGroups() const;

  SharedGroups& _first;
  const size_t _threads;
  const size_t _expected_rows;
  const double _least_new_part;
  Phase _phase = Phase::Looks;
  size_t _rest_rows = 0;
  size_t _offered = 0;
  size_t _phase_began = 0;
  size_t _created = 0;
  size_t _shared_before = 0;
  size_t _unchecked_chunks = 0;
  GrowingSteps _steps;
  ChunkPart _groups;
  ChunkPart _payload;
  duckdb::GroupRuns _runs;
  duckdb::Vector _hashes{duckdb::LogicalType::HASH};
  duckdb::SelectionVector _sel{STANDARD_VECTOR_SIZE};
  SelectedGroups _selected;
};

class FoundGroups {
 public:
  FoundGroups(CountedGroups& found, size_t threads);

  void AddTo(duckdb::GroupedAggregateHashTable& table,
             duckdb::DataChunk& groups);

 private:
  CountedGroups& _found;
  GrowingSteps _steps;
  ChunkPart _groups;
  duckdb::DataChunk _no_payload;
  const std::vector<duckdb::idx_t> _no_filter;
};

}  // namespace irs
