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

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/common/types/string_type.hpp"
#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

class FrequentItems final {
 public:
  static constexpr uint32_t kMaxLimit = 1'000'000;
  static constexpr uint32_t kMinCounters = 256;
  static constexpr uint32_t kCountersPerItem = 4;
  static constexpr uint32_t kCellsPerCounter = 8;

  static constexpr uint32_t CountersFor(uint32_t limit) noexcept {
    return std::max(kMinCounters, std::bit_ceil(kCountersPerItem * limit));
  }

  static constexpr uint32_t CellsFor(uint32_t limit) noexcept {
    return kCellsPerCounter * CountersFor(limit);
  }

  static constexpr uint64_t IdOf(uint64_t value) noexcept {
    value ^= value >> 32;
    value *= kMix;
    value ^= value >> 32;
    value *= kMix;
    return value ^ (value >> 32);
  }

  static constexpr uint64_t ValueOf(uint64_t id) noexcept {
    id ^= id >> 32;
    id *= kUnmix;
    id ^= id >> 32;
    id *= kUnmix;
    return id ^ (id >> 32);
  }

  void Initialize(uint32_t limit, bool has_text) noexcept {
    SDB_ASSERT(Empty() && limit != 0 && limit <= kMaxLimit);
    _limit = limit;
    _has_text = has_text;
  }

  bool Empty() const noexcept { return _limit == 0; }

  bool Exact() const noexcept { return _tail == nullptr; }

  uint32_t Limit() const noexcept { return _limit; }

  uint32_t Size() const noexcept { return _size; }

  uint64_t Id(uint32_t at) const noexcept {
    SDB_ASSERT(at < _size);
    return Ids()[at];
  }

  uint64_t Count(uint32_t at) const noexcept {
    SDB_ASSERT(at < _size);
    return Counts()[at];
  }

  const duckdb::string_t& Text(uint32_t at) const noexcept {
    SDB_ASSERT(at < _size && _has_text);
    return Texts()[at];
  }

  uint32_t TailSize() const noexcept {
    return Exact() ? 0 : kCellsPerCounter * _capacity;
  }

  uint64_t TailCount(uint32_t cell) const noexcept {
    SDB_ASSERT(cell < TailSize());
    return _tail[cell] == kFullCell ? _threshold : _tail[cell];
  }

  bool Contains(uint64_t id) const noexcept { return Find(id) != kMissing; }

  uint64_t UpperBound(uint64_t id) const noexcept {
    const auto at = Find(id);
    if (at != kMissing) {
      return Counts()[at];
    }
    return Exact() ? 0 : TailCount(CellOf(id));
  }

  IRS_FORCE_INLINE void Prefetch(uint64_t id) const noexcept {
    if (_capacity > kScanned) {
      __builtin_prefetch(Slots() + SlotOf(id));
    } else if (_capacity != 0) {
      __builtin_prefetch(Ids());
      __builtin_prefetch(Counts(), 1);
    }
  }

  IRS_FORCE_INLINE bool TryAdd(uint64_t id, uint64_t weight) const noexcept {
    const auto at = Find(id);
    if (at != kMissing) {
      Counts()[at] += weight;
      return true;
    }
    return !Exact() && TryAddToTail(id, weight);
  }

  void Admit(uint64_t id, uint64_t weight, const duckdb::string_t& text,
             duckdb::ArenaAllocator& arena);

  template<typename TextOf>
  void Add(const uint64_t* ids, const uint32_t* rows, size_t count,
           TextOf&& text_of, duckdb::ArenaAllocator& arena) {
    for (size_t i = 0; i != count;) {
      const auto items = *this;
      while (i != count && items.TryAdd(ids[rows ? rows[i] : i], 1)) {
        ++i;
      }
      if (i != count) {
        const size_t row = rows ? rows[i] : i;
        Admit(ids[row], 1, text_of(row), arena);
        ++i;
      }
    }
  }

  void Merge(const FrequentItems& other, bool take,
             duckdb::ArenaAllocator& arena);

  void Restore(uint64_t id, uint64_t count, const duckdb::string_t& text,
               duckdb::ArenaAllocator& arena);

  void RestoreTail(std::span<const uint64_t> counts,
                   duckdb::ArenaAllocator& arena);

 private:
  struct Cut {
    bool Keeps(uint64_t value) noexcept {
      if (value != count) {
        return value > count;
      }
      if (equal == 0) {
        return false;
      }
      --equal;
      return true;
    }

    uint64_t count;
    size_t equal;
  };

  static constexpr uint64_t kMix = 0xd6e8feb86659fd93;
  static constexpr uint64_t kUnmix = 0xcfee444d8b59a89b;
  static_assert(kMix * kUnmix == 1);

  static constexpr uint32_t kMissing = ~uint32_t{0};
  static constexpr uint32_t kFullCell = ~uint32_t{0};
  static constexpr uint32_t kScanned = 8;
  static constexpr uint32_t kGrowth = 4;
  static constexpr uint32_t kTagShift = 24;
  static constexpr size_t kFirstHeap = 64;
  static_assert(kCountersPerItem * kMaxLimit < uint32_t{1} << kTagShift);

  uint64_t* Ids() const noexcept {
    return reinterpret_cast<uint64_t*>(_memory);
  }

  uint64_t* Counts() const noexcept { return Ids() + _capacity; }

  uint32_t* Slots() const noexcept {
    SDB_ASSERT(_capacity > kScanned);
    return reinterpret_cast<uint32_t*>(Counts() + _capacity);
  }

  duckdb::string_t* Texts() const noexcept {
    SDB_ASSERT(_has_text);
    return reinterpret_cast<duckdb::string_t*>(
      _memory + (SlotCount() * sizeof(uint32_t)) +
      (2 * sizeof(uint64_t) * _capacity));
  }

  size_t SlotCount() const noexcept {
    return _capacity > kScanned ? size_t{2} * _capacity : 0;
  }

  size_t MemorySize() const noexcept {
    return (2 * sizeof(uint64_t) * _capacity) +
           (SlotCount() * sizeof(uint32_t)) +
           (_has_text ? sizeof(duckdb::string_t) * _capacity : 0);
  }

  IRS_FORCE_INLINE uint32_t SlotOf(uint64_t id) const noexcept {
    return static_cast<uint32_t>(id >> std::countl_zero(uint64_t{_capacity}));
  }

  static constexpr uint32_t TagOf(uint64_t id) noexcept {
    return static_cast<uint32_t>(id) << kTagShift;
  }

  IRS_FORCE_INLINE uint32_t CellOf(uint64_t id) const noexcept {
    return static_cast<uint32_t>(id >> 8) &
           ((kCellsPerCounter * _capacity) - 1);
  }

  IRS_FORCE_INLINE uint32_t Find(uint64_t id) const noexcept {
    const auto* const ids = Ids();
    if (_capacity <= kScanned) {
      for (uint32_t at = 0; at != _size; ++at) {
        if (ids[at] == id) {
          return at;
        }
      }
      return kMissing;
    }
    const auto* const slots = Slots();
    const auto mask = (2 * _capacity) - 1;
    const auto tag = TagOf(id);
    for (auto slot = SlotOf(id); slots[slot] != 0; slot = (slot + 1) & mask) {
      const auto next = slots[slot] ^ tag;
      if (next >> kTagShift == 0 && ids[next - 1] == id) {
        return next - 1;
      }
    }
    return kMissing;
  }

  IRS_FORCE_INLINE bool TryAddToTail(uint64_t id,
                                     uint64_t weight) const noexcept {
    auto& cell = _tail[CellOf(id)];
    const auto count = cell + weight;
    if (count > std::min<uint64_t>(_threshold, kFullCell - 1)) {
      return false;
    }
    cell = static_cast<uint32_t>(count);
    return true;
  }

  void AddToTail(uint64_t id, uint64_t count) const noexcept {
    auto& cell = _tail[CellOf(id)];
    cell = std::max(
      cell, static_cast<uint32_t>(std::min<uint64_t>(count, kFullCell)));
  }

  static Cut CutOf(std::span<uint64_t> counts, size_t kept) noexcept;

  void Append(uint64_t id, uint64_t count, const duckdb::string_t& text,
              duckdb::ArenaAllocator& arena);
  duckdb::string_t Keep(const duckdb::string_t& text,
                        duckdb::ArenaAllocator& arena);
  void MoveTexts(char* heap) noexcept;
  void Link(uint32_t at) const noexcept;
  void LinkAll() const noexcept;
  void Drop(Cut& cut) noexcept;
  void Reserve(uint32_t capacity, duckdb::ArenaAllocator& arena);
  void AllocateTail(duckdb::ArenaAllocator& arena);
  void MakeRoom(duckdb::ArenaAllocator& arena);
  FrequentItems Clone(duckdb::ArenaAllocator& arena) const;
  void AddItems(const FrequentItems& other, duckdb::ArenaAllocator& arena);
  void MergeTails(const FrequentItems& other, duckdb::ArenaAllocator& arena);

  duckdb::data_ptr_t _memory;
  uint32_t* _tail;
  char* _heap;
  size_t _heap_size;
  size_t _heap_capacity;
  uint64_t _threshold;
  uint32_t _size;
  uint32_t _capacity;
  uint32_t _limit;
  bool _has_text;
};

}  // namespace irs
