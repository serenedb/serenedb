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

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <utility>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/quantile/key.hpp"

namespace irs::quantile {

template<typename T>
class KllDigest final {
 public:
  static constexpr size_t kBatch = 512;

  uint64_t Count() const noexcept { return _count; }

  void Add(std::span<const T> values) {
    while (!values.empty()) {
      const auto batch = values.first(std::min(values.size(), kBatch));
      Run run;
      absl::c_copy(batch, run.items.begin());
      run.size = batch.size();
      const auto sorted = run.Items();
      absl::c_sort(sorted);
      Widen(sorted.front(), sorted.back());
      _count += run.size;
      Compact(nullptr, run);
      values = values.subspan(batch.size());
    }
  }

  void Merge(const KllDigest& other) {
    if (other._count == 0) {
      return;
    }
    if (_count == 0) {
      *this = other;
      return;
    }
    Widen(other._min, other._max);
    _count += other._count;
    Run carried;
    Compact(&other, carried);
  }

  void Quantiles(std::span<const float> positions, T* out) const {
    SDB_ASSERT(_count != 0);
    std::array<std::array<Weighted, kItems>, 2> buffers;
    size_t current = 0;
    size_t size = 0;
    for (size_t level = 0; level != _levels; ++level) {
      const auto items = Level(level);
      auto& to = buffers[current ^ 1];
      auto* end = to.data();
      const auto* from = buffers[current].data();
      const auto* const from_end = from + size;
      for (const auto item : items) {
        while (from != from_end && from->value < item) {
          *end++ = *from++;
        }
        *end++ = {.value = item, .rank = uint64_t{1} << level};
      }
      end = std::copy(from, from_end, end);
      size = static_cast<size_t>(end - to.data());
      current ^= 1;
    }
    const auto items = std::span{buffers[current]}.first(size);
    uint64_t rank = 0;
    for (auto& item : items) {
      rank += item.rank;
      item.rank = rank;
    }
    SDB_ASSERT(rank == _count);
    for (const auto position : positions) {
      const auto wanted = static_cast<uint64_t>(
        static_cast<double>(position) * static_cast<double>(_count - 1));
      if (wanted == 0) {
        *out++ = _min;
      } else if (wanted >= _count - 1) {
        *out++ = _max;
      } else {
        *out++ = absl::c_partition_point(items, [&](const Weighted& item) {
                   return item.rank <= wanted;
                 })->value;
      }
    }
  }

  template<typename Writer>
  void Write(Writer& writer) const {
    writer.Varint(_levels);
    writer.Values(std::span{&_min, 1});
    writer.Values(std::span{&_max, 1});
    for (size_t level = 0; level != _levels; ++level) {
      const auto items = Level(level);
      writer.Varint(items.size());
      writer.Values(items);
    }
  }

  template<typename Reader>
  void Read(Reader& reader) {
    const auto levels = reader.Varint();
    if (levels == 0 || levels > kLevels) {
      reader.Fail("unexpected number of levels");
    }
    reader.Values(std::span{&_min, 1});
    reader.Values(std::span{&_max, 1});
    _count = 0;
    _levels = 0;
    uint32_t used = 0;
    while (_levels != levels) {
      const auto size = reader.Varint();
      if (size > kItems - used) {
        reader.Fail("too many values");
      }
      const auto items = std::span{_items}.subspan(used, size);
      reader.Values(items);
      for (size_t i = 0; i != items.size(); ++i) {
        if (items[i] < _min || _max < items[i] ||
            (i != 0 && items[i] < items[i - 1])) {
          reader.Fail("the values are not in ascending order");
        }
      }
      if (size > (kMaxCount - _count) >> _levels) {
        reader.Fail("too many values");
      }
      _count += size << _levels;
      used += static_cast<uint32_t>(size);
      _ends[_levels++] = used;
    }
    if (_count == 0) {
      reader.Fail("no values");
    }
  }

 private:
  static constexpr size_t kTop = 200;
  static constexpr size_t kLowest = 8;
  static constexpr size_t kLevels = 56;
  static constexpr uint64_t kMaxCount = uint64_t{1} << 62;

  static constexpr auto kCapacities = [] {
    std::array<uint32_t, kLevels> capacities{};
    double capacity = kTop;
    for (auto& value : capacities) {
      value = static_cast<uint32_t>(
        std::max(capacity + 0.5, static_cast<double>(kLowest)));
      capacity *= 2.0 / 3.0;
    }
    return capacities;
  }();

  static constexpr auto kTotals = [] {
    std::array<uint32_t, kLevels + 1> totals{};
    for (size_t i = 0; i != kLevels; ++i) {
      totals[i + 1] = totals[i] + kCapacities[i];
    }
    return totals;
  }();

  static constexpr size_t kItems = kTotals[kLevels];

  struct Weighted {
    T value;
    uint64_t rank;
  };

  struct Run {
    std::array<T, 3 * kItems + kBatch> items;
    size_t size = 0;

    std::span<T> Items() noexcept { return std::span{items}.first(size); }

    void Merge(std::span<const T> lhs, std::span<const T> rhs) {
      size = static_cast<size_t>(std::merge(lhs.begin(), lhs.end(), rhs.begin(),
                                            rhs.end(), items.begin()) -
                                 items.begin());
    }
  };

  std::span<const T> Level(size_t level) const noexcept {
    const auto first = level == 0 ? 0 : _ends[level - 1];
    return std::span{_items}.subspan(first, _ends[level] - first);
  }

  void Widen(T min, T max) noexcept {
    const bool empty = _count == 0;
    _min = empty || min < _min ? min : _min;
    _max = empty || _max < max ? max : _max;
  }

  size_t RandomBit() noexcept {
    _random ^= _random << 13;
    _random ^= _random >> 7;
    _random ^= _random << 17;
    return _random >> 63;
  }

  void Compact(const KllDigest* other, Run& carried) {
    size_t levels = std::max<size_t>(_levels, 1);
    size_t total = carried.size + (_levels == 0 ? 0 : _ends[_levels - 1]);
    if (other) {
      levels = std::max<size_t>(levels, other->_levels);
      total += other->_ends[other->_levels - 1];
    }
    std::array<T, kItems> out;
    std::array<uint32_t, kLevels> ends;
    uint32_t used = 0;
    Run merged;
    Run level_items;
    for (size_t level = 0; level != levels; ++level) {
      const auto own = level < _levels ? Level(level) : std::span<const T>{};
      if (other && level < other->_levels) {
        level_items.Merge(own, other->Level(level));
        merged.Merge(level_items.Items(), carried.Items());
      } else {
        merged.Merge(own, carried.Items());
      }
      carried.size = 0;
      std::span<const T> kept = merged.Items();
      if (total >= kTotals[levels] &&
          merged.size >= kCapacities[levels - 1 - level] && merged.size > 1) {
        const auto single = merged.size & 1;
        const auto first = single + RandomBit();
        const auto half = merged.size / 2;
        for (size_t i = 0; i != half; ++i) {
          carried.items[i] = merged.items[first + 2 * i];
        }
        carried.size = half;
        total -= half;
        kept = kept.first(single);
        if (level + 1 == levels) {
          SDB_ASSERT(levels != kLevels);
          ++levels;
        }
      }
      SDB_ASSERT(kept.size() <= kItems - used);
      absl::c_copy(kept, out.begin() + used);
      used += static_cast<uint32_t>(kept.size());
      ends[level] = used;
    }
    SDB_ASSERT(carried.size == 0);
    _levels = static_cast<uint32_t>(levels);
    std::copy_n(out.begin(), used, _items.begin());
    std::copy_n(ends.begin(), levels, _ends.begin());
  }

  uint64_t _count = 0;
  uint64_t _random = 0x9E3779B97F4A7C15;
  T _min;
  T _max;
  uint32_t _levels = 0;
  std::array<uint32_t, kLevels> _ends;
  std::array<T, kItems> _items;
};

}  // namespace irs::quantile
