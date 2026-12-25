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

#include <absl/algorithm/container.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>

#include "iresearch/storage/arena_allocator.hpp"
#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/default_init_allocator.hpp"
#include "iresearch/utils/shared.hpp"

namespace irs {

class SetSketch final {
 public:
  using HashList = ScratchVector<uint64_t>;

  static constexpr uint32_t kMinLimit = 16;
  static constexpr uint32_t kDefaultLimit = 4096;
  static constexpr uint32_t kMaxLimit = uint32_t{1} << 20;
  static constexpr uint64_t kEverything = ~uint64_t{0};

  static double Count(size_t size, uint64_t threshold) noexcept {
    const auto found = static_cast<double>(size);
    return threshold == kEverything
             ? found
             : found * 0x1p64 / static_cast<double>(threshold);
  }

  static std::optional<double> Jaccard(const SetSketch& lhs,
                                       const SetSketch& rhs) noexcept;

  uint32_t Limit() const noexcept { return _limit; }

  uint64_t Threshold() const noexcept { return _threshold; }

  std::span<const uint64_t> Hashes() const noexcept { return _hashes; }

  double Count() const noexcept { return Count(_hashes.size(), _threshold); }

  template<typename Collect>
  void Assign(uint32_t limit, uint64_t threshold, Collect&& collect) {
    _limit = limit;
    _threshold = threshold;
    collect(_hashes);
    absl::c_sort(_hashes);
    Trim();
    SDB_ASSERT(IsOrdered());
  }

  void Union(const SetSketch& lhs, const SetSketch& rhs);
  void Intersect(const SetSketch& lhs, const SetSketch& rhs);
  void Except(const SetSketch& lhs, const SetSketch& rhs);

  template<typename Writer>
  void Write(Writer& writer) const {
    writer.Varint(_limit);
    writer.Varint(_hashes.size());
    writer.Values(std::span{&_threshold, 1});
    std::array<uint8_t, kGroup * sizeof(uint64_t)> packed;
    const std::span hashes{_hashes};
    const auto grouped = hashes.size() / kGroup * kGroup;
    uint64_t previous = 0;
    for (size_t first = 0; first != grouped; first += kGroup) {
      const auto group = hashes.subspan(first, kGroup);
      const auto width = Pack(group.data(), previous, packed.data());
      writer.Values(std::span{&width, 1});
      writer.Values(std::span{packed}.first(kGroup / 8 * width));
      previous = group.back();
    }
    writer.Values(hashes.subspan(grouped));
  }

  template<typename Reader>
  void Read(Reader& reader) {
    const auto size = ReadHead(reader);
    std::array<uint8_t, kGroup * sizeof(uint64_t)> packed;
    _hashes.clear();
    const auto grouped = size / kGroup * kGroup;
    uint64_t previous = 0;
    for (size_t first = 0; first != grouped; first += kGroup) {
      uint8_t width;
      reader.Values(std::span{&width, 1});
      if (width > 8 * sizeof(uint64_t)) {
        reader.Fail("a value is too wide");
      }
      reader.Values(std::span{packed}.first(kGroup / 8 * width));
      _hashes.resize(first + kGroup);
      Unpack(packed.data(), width, previous, _hashes.data() + first);
      previous = _hashes.back();
    }
    if (reader.Remaining() != (size - grouped) * sizeof(uint64_t)) {
      reader.Fail("unexpected size");
    }
    _hashes.resize(size);
    reader.Values(std::span{_hashes}.subspan(grouped));
    if (!IsOrdered()) {
      reader.Fail("a value is out of order");
    }
  }

  template<typename Reader>
  static double ReadCount(Reader& reader) {
    SetSketch head;
    const auto size = head.ReadHead(reader);
    return Count(size, head._threshold);
  }

 private:
  static constexpr size_t kGroup = 32;

  static uint8_t Pack(const uint64_t* hashes, uint64_t previous,
                      uint8_t* packed);
  static void Unpack(const uint8_t* packed, uint8_t width, uint64_t previous,
                     uint64_t* hashes);

  template<typename Reader>
  size_t ReadHead(Reader& reader) {
    const auto limit = reader.Varint();
    const auto size = reader.Varint();
    if (limit > kMaxLimit || size > limit) {
      reader.Fail("a set is too large");
    }
    _limit = static_cast<uint32_t>(limit);
    reader.Values(std::span{&_threshold, 1});
    if (_threshold == 0) {
      reader.Fail("a value is out of range");
    }
    return size;
  }

  bool IsOrdered() const noexcept;
  std::span<const uint64_t> Below(uint64_t threshold) const noexcept;
  void Start(const SetSketch& lhs, const SetSketch& rhs) noexcept;

  void Trim() {
    if (_hashes.size() > _limit) {
      _threshold = _hashes[_limit];
      _hashes.resize(_limit);
    }
  }

  uint32_t _limit = 0;
  uint64_t _threshold = kEverything;
  HashList _hashes;
};

class SetCollector final {
 public:
  bool Empty() const noexcept { return _limit == 0; }

  void Initialize(uint32_t limit) noexcept {
    SDB_ASSERT(Empty() && limit >= SetSketch::kMinLimit &&
               limit <= SetSketch::kMaxLimit);
    _limit = limit;
    _threshold = SetSketch::kEverything;
  }

  IRS_FORCE_INLINE void Prefetch(uint64_t hash) const noexcept {
    if (_slot_count != 0) {
      __builtin_prefetch(_slots + (hash & (_slot_count - 1)), 1);
    }
  }

  IRS_FORCE_INLINE void Add(uint64_t hash, duckdb::ArenaAllocator& arena) {
    SDB_ASSERT(!Empty());
    if (hash < _threshold) {
      Keep(hash + (hash == 0), arena);
    }
  }

  void Add(const uint64_t* hashes, const uint32_t* rows, size_t count,
           duckdb::ArenaAllocator& arena);
  void Add(const SetSketch& set, duckdb::ArenaAllocator& arena);
  void Merge(const SetCollector& other, bool take,
             duckdb::ArenaAllocator& arena);
  void Finish(SetSketch& set) const;

 private:
  using HashList = SetSketch::HashList;

  static constexpr uint32_t kFirstSlots = 8;
  static constexpr uint32_t kGrowth = 4;

  uint32_t Room() const noexcept { return _slot_count / 4 * 3; }

  std::span<const uint64_t> Slots() const noexcept {
    return {_slots, _slot_count};
  }

  IRS_FORCE_INLINE void Keep(uint64_t hash, duckdb::ArenaAllocator& arena) {
    while (!TryKeep(hash)) {
      MakeRoom(arena);
      if (hash >= _threshold) {
        return;
      }
    }
  }

  IRS_FORCE_INLINE bool TryKeep(uint64_t hash) noexcept {
    if (_slot_count == 0) {
      return false;
    }
    const auto mask = _slot_count - 1;
    auto slot = static_cast<uint32_t>(hash) & mask;
    for (; _slots[slot] != 0; slot = (slot + 1) & mask) {
      if (_slots[slot] == hash) {
        return true;
      }
    }
    if (_size == Room()) {
      return false;
    }
    _slots[slot] = hash;
    ++_size;
    return true;
  }

  void Collect(HashList& hashes) const;
  void Refill(std::span<const uint64_t> hashes) noexcept;
  void MakeRoom(duckdb::ArenaAllocator& arena);
  void Lower(uint64_t threshold);
  SetCollector Clone(duckdb::ArenaAllocator& arena) const;

  uint64_t* _slots;
  uint64_t _threshold;
  uint32_t _slot_count;
  uint32_t _size;
  uint32_t _limit;
};

}  // namespace irs
