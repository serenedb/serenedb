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

#include "iresearch/utils/set_sketch.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <bit>
#include <cstring>

#include "iresearch/common/bitpacking.hpp"

namespace irs {
namespace {

using duckdb::BitpackingPrimitives;

IRS_FORCE_INLINE bool AnyBelow(const uint64_t* hashes, size_t count,
                               uint64_t threshold) noexcept {
  uint64_t any = 0;
  for (size_t i = 0; i != count; ++i) {
    any |= static_cast<uint64_t>(hashes[i] < threshold);
  }
  return any != 0;
}

}  // namespace

std::optional<double> SetSketch::Jaccard(const SetSketch& lhs,
                                         const SetSketch& rhs) noexcept {
  const auto threshold = std::min(lhs._threshold, rhs._threshold);
  const auto left = lhs.Below(threshold);
  const auto right = rhs.Below(threshold);
  const size_t limit = std::max(lhs._limit, rhs._limit);
  size_t all = 0;
  size_t both = 0;
  size_t i = 0;
  size_t j = 0;
  while (all != limit && i != left.size() && j != right.size()) {
    const auto x = left[i];
    const auto y = right[j];
    both += x == y;
    i += x <= y;
    j += y <= x;
    ++all;
  }
  all = std::min(limit, all + (left.size() - i) + (right.size() - j));
  if (all == 0) {
    return std::nullopt;
  }
  return static_cast<double>(both) / static_cast<double>(all);
}

void SetSketch::Union(const SetSketch& lhs, const SetSketch& rhs) {
  Start(lhs, rhs);
  const auto left = lhs.Below(_threshold);
  const auto right = rhs.Below(_threshold);
  const auto most = std::min(size_t{_limit} + 1, left.size() + right.size());
  _hashes.resize(most);
  size_t count = 0;
  size_t i = 0;
  size_t j = 0;
  while (count != most && i != left.size() && j != right.size()) {
    const auto x = left[i];
    const auto y = right[j];
    _hashes[count++] = std::min(x, y);
    i += x <= y;
    j += y <= x;
  }
  for (const auto rest : {left.subspan(i), right.subspan(j)}) {
    const auto added = std::min(most - count, rest.size());
    absl::c_copy(rest.first(added), _hashes.begin() + count);
    count += added;
  }
  if (count > _limit) {
    count = _limit;
    _threshold = _hashes[count];
  }
  _hashes.resize(count);
}

void SetSketch::Intersect(const SetSketch& lhs, const SetSketch& rhs) {
  Start(lhs, rhs);
  const auto left = lhs.Below(_threshold);
  const auto right = rhs.Below(_threshold);
  _hashes.resize(std::min(left.size(), right.size()) + 1);
  size_t count = 0;
  size_t i = 0;
  size_t j = 0;
  while (i != left.size() && j != right.size()) {
    const auto x = left[i];
    const auto y = right[j];
    _hashes[count] = x;
    count += x == y;
    i += x <= y;
    j += y <= x;
  }
  _hashes.resize(count);
}

void SetSketch::Except(const SetSketch& lhs, const SetSketch& rhs) {
  Start(lhs, rhs);
  const auto left = lhs.Below(_threshold);
  const auto right = rhs.Below(_threshold);
  _hashes.resize(left.size() + 1);
  size_t count = 0;
  size_t i = 0;
  size_t j = 0;
  while (i != left.size() && j != right.size()) {
    const auto x = left[i];
    const auto y = right[j];
    _hashes[count] = x;
    count += x < y;
    i += x <= y;
    j += y <= x;
  }
  const auto rest = left.subspan(i);
  absl::c_copy(rest, _hashes.begin() + count);
  _hashes.resize(count + rest.size());
}

uint8_t SetSketch::Pack(const uint64_t* hashes, uint64_t previous,
                        uint8_t* packed) noexcept {
  std::array<uint64_t, kGroup> steps;
  uint64_t bits = 0;
  steps[0] = hashes[0] - previous;
  for (size_t i = 1; i != kGroup; ++i) {
    steps[i] = hashes[i] - hashes[i - 1];
  }
  for (const auto step : steps) {
    bits |= step;
  }
  const auto width = static_cast<uint8_t>(std::bit_width(bits));
  BitpackingPrimitives::PackBuffer<uint64_t, true>(packed, steps.data(), kGroup,
                                                   width);
  return width;
}

void SetSketch::Unpack(const uint8_t* packed, uint8_t width, uint64_t previous,
                       uint64_t* hashes) noexcept {
  BitpackingPrimitives::UnPackBlock<uint64_t>(
    reinterpret_cast<duckdb::data_ptr_t>(hashes), packed, width);
  for (size_t i = 0; i != kGroup; ++i) {
    previous += hashes[i];
    hashes[i] = previous;
  }
}

bool SetSketch::IsOrdered() const noexcept {
  uint64_t previous = 0;
  bool ordered = true;
  for (const auto hash : _hashes) {
    ordered &= previous < hash;
    previous = hash;
  }
  return ordered && previous < _threshold;
}

std::span<const uint64_t> SetSketch::Below(uint64_t threshold) const noexcept {
  const std::span hashes{_hashes};
  if (threshold == _threshold) {
    return hashes;
  }
  return hashes.first(static_cast<size_t>(
    absl::c_lower_bound(hashes, threshold) - hashes.begin()));
}

void SetSketch::Start(const SetSketch& lhs, const SetSketch& rhs) {
  SDB_ASSERT(this != &lhs && this != &rhs);
  _limit = std::max(lhs._limit, rhs._limit);
  _threshold = std::min(lhs._threshold, rhs._threshold);
}

void SetCollector::Add(const uint64_t* hashes, const uint32_t* rows,
                       size_t count, duckdb::ArenaAllocator& arena) {
  constexpr size_t kBatch = 64;
  std::array<uint64_t, kBatch> gathered;
  for (size_t first = 0; first < count; first += kBatch) {
    const auto size = std::min(kBatch, count - first);
    const auto* batch = hashes + first;
    if (rows) {
      for (size_t i = 0; i != size; ++i) {
        gathered[i] = hashes[rows[first + i]];
      }
      batch = gathered.data();
    }
    if (!AnyBelow(batch, size, _threshold)) {
      continue;
    }
    for (const auto hash : std::span{batch, size}) {
      Add(hash, arena);
    }
  }
}

void SetCollector::Add(const SetSketch& set, duckdb::ArenaAllocator& arena) {
  if (set.Limit() == 0) {
    return;
  }
  if (Empty()) {
    Initialize(std::max(set.Limit(), SetSketch::kMinLimit));
  }
  _limit = std::max(_limit, set.Limit());
  Lower(set.Threshold());
  for (const auto hash : set.Hashes()) {
    if (hash >= _threshold) {
      break;
    }
    Keep(hash, arena);
  }
}

void SetCollector::Merge(const SetCollector& other, bool take,
                         duckdb::ArenaAllocator& arena) {
  if (other.Empty()) {
    return;
  }
  if (Empty()) {
    *this = take ? other : other.Clone(arena);
    return;
  }
  auto added = other;
  if (take && other._size > _size) {
    added = *this;
    *this = other;
  }
  _limit = std::max(_limit, added._limit);
  Lower(added._threshold);
  for (const auto hash : added.Slots()) {
    if (hash != 0 && hash < _threshold) {
      Keep(hash, arena);
    }
  }
}

void SetCollector::Finish(SetSketch& set) const {
  auto& hashes = set._hashes;
  Collect(hashes);
  absl::c_sort(hashes);
  set._limit = _limit;
  set._threshold = Empty() ? SetSketch::kEverything : _threshold;
  if (hashes.size() > _limit) {
    set._threshold = hashes[_limit];
    hashes.resize(_limit);
  }
  SDB_ASSERT(set.IsOrdered());
}

void SetCollector::Collect(std::vector<uint64_t>& hashes) const {
  hashes.resize(_size + size_t{_slot_count != 0});
  size_t count = 0;
  for (const auto hash : Slots()) {
    hashes[count] = hash;
    count += hash != 0;
  }
  SDB_ASSERT(count == _size);
  hashes.resize(count);
}

void SetCollector::Refill(std::span<const uint64_t> hashes) noexcept {
  SDB_ASSERT(hashes.size() <= Room());
  std::memset(_slots, 0, _slot_count * sizeof(uint64_t));
  const auto mask = _slot_count - 1;
  for (const auto hash : hashes) {
    auto slot = static_cast<uint32_t>(hash) & mask;
    while (_slots[slot] != 0) {
      slot = (slot + 1) & mask;
    }
    _slots[slot] = hash;
  }
  _size = static_cast<uint32_t>(hashes.size());
}

void SetCollector::MakeRoom(duckdb::ArenaAllocator& arena) {
  std::vector<uint64_t> hashes;
  Collect(hashes);
  const auto last = 2 * std::bit_ceil(_limit);
  if (_slot_count < last) {
    _slot_count = std::clamp(kGrowth * _slot_count, kFirstSlots, last);
    _slots = reinterpret_cast<uint64_t*>(
      arena.AllocateAligned(_slot_count * sizeof(uint64_t)));
    Refill(hashes);
    return;
  }
  const auto first_dropped = hashes.begin() + _limit;
  absl::c_nth_element(hashes, first_dropped);
  _threshold = *first_dropped;
  Refill(std::span{hashes}.first(_limit));
}

void SetCollector::Lower(uint64_t threshold) {
  if (threshold >= _threshold) {
    return;
  }
  _threshold = threshold;
  if (_size == 0) {
    return;
  }
  std::vector<uint64_t> hashes;
  Collect(hashes);
  std::erase_if(hashes, [&](uint64_t hash) { return hash >= threshold; });
  Refill(hashes);
}

SetCollector SetCollector::Clone(duckdb::ArenaAllocator& arena) const {
  auto clone = *this;
  if (_slot_count != 0) {
    const auto size = _slot_count * sizeof(uint64_t);
    clone._slots = reinterpret_cast<uint64_t*>(arena.AllocateAligned(size));
    std::memcpy(clone._slots, _slots, size);
  }
  return clone;
}

}  // namespace irs
