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
#include <cstddef>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/sort/moves.hpp"

namespace irs::ordering {

inline constexpr size_t kMergedTogether = 4096;
inline constexpr size_t kLeastMergeRoom = 6 * kMergedTogether;

namespace detail {

template<typename T, typename Less>
class TwoSides {
 public:
  TwoSides(std::span<const T> lhs, std::span<const T> rhs, Less less)
    : _lhs{lhs}, _rhs{rhs}, _less{less} {}

  size_t Left() const { return _lhs.size() + _rhs.size(); }
  size_t LeftInFirst() const { return _lhs.size(); }
  size_t LeftInSecond() const { return _rhs.size(); }

  void Take(T* to, size_t count) {
    constexpr size_t kItemsPerStretch = 32;
    const size_t of_first = _last_of_first = ItemsOfFirst(count);
    const auto lhs = _lhs.first(of_first);
    const auto rhs = _rhs.first(count - of_first);
    if (lhs.size() * kItemsPerStretch < count) {
      TakeStretches(lhs, rhs, to, [&](const T& item) {
        return [&](const T& other) { return _less(other, item); };
      });
    } else if (rhs.size() * kItemsPerStretch < count) {
      TakeStretches(rhs, lhs, to, [&](const T& item) {
        return [&](const T& other) { return !_less(item, other); };
      });
    } else {
      TakeFromBothEnds(lhs, rhs, to);
    }
    _lhs = _lhs.subspan(lhs.size());
    _rhs = _rhs.subspan(rhs.size());
  }

 private:
  size_t ItemsOfFirst(size_t count) const {
    constexpr size_t kNear = 32;
    constexpr size_t kGrowth = 4;
    const auto are_too_many = [&](size_t of_first) {
      return _less(_rhs[count - of_first - 1], _lhs[of_first]);
    };
    size_t low = count > _rhs.size() ? count - _rhs.size() : 0;
    size_t high = std::min(count, _lhs.size());
    const size_t guess = std::clamp(_last_of_first, low, high);
    size_t step = kNear;
    if (guess != high && !are_too_many(guess)) {
      low = guess + 1;
      for (; low + step < high && !are_too_many(low + step); step *= kGrowth) {
        low += step + 1;
      }
      high = std::min(high, low + step);
    } else {
      high = guess;
      for (; high - low > step && are_too_many(high - step); step *= kGrowth) {
        high -= step;
      }
      low = high - low > step ? high - step + 1 : low;
    }
    while (low < high) {
      const size_t middle = low + (high - low) / 2;
      if (are_too_many(middle)) {
        high = middle;
      } else {
        low = middle + 1;
      }
    }
    return low;
  }

  template<typename ComeBefore>
  static void TakeStretches(std::span<const T> few, std::span<const T> many,
                            T* to, ComeBefore come_before) {
    for (const T& item : few) {
      const auto end = absl::c_partition_point(many, come_before(item));
      to = std::copy(many.begin(), end, to);
      *to++ = item;
      many = {end, many.end()};
    }
    std::copy(many.begin(), many.end(), to);
  }

  void TakeFromBothEnds(std::span<const T> lhs, std::span<const T> rhs,
                        T* to) const {
    const T* first_lhs = lhs.data();
    const T* first_rhs = rhs.data();
    const T* end_lhs = first_lhs + lhs.size();
    const T* end_rhs = first_rhs + rhs.size();
    const T* const lhs_end = end_lhs;
    const T* const rhs_end = end_rhs;
    size_t left = lhs.size() + rhs.size();
    T* end_to = to + left;
    while (left > 1) {
      const auto steps = static_cast<size_t>(std::min(
        {static_cast<ptrdiff_t>(left / 2), lhs_end - first_lhs,
         rhs_end - first_rhs, end_lhs - lhs.data(), end_rhs - rhs.data()}));
      if (steps == 0) {
        break;
      }
      for (size_t i = 0; i < steps; ++i) {
        const bool takes_rhs = _less(*first_rhs, *first_lhs);
        CopyOne(to++, Pick(takes_rhs, first_rhs, first_lhs));
        first_rhs += takes_rhs;
        first_lhs += !takes_rhs;
        const bool takes_last_lhs = _less(end_rhs[-1], end_lhs[-1]);
        CopyOne(--end_to, Pick(takes_last_lhs, end_lhs, end_rhs) - 1);
        end_lhs -= takes_last_lhs;
        end_rhs -= !takes_last_lhs;
      }
      left -= 2 * steps;
    }
    std::merge(first_lhs, end_lhs, first_rhs, end_rhs, to, _less);
  }

  std::span<const T> _lhs;
  std::span<const T> _rhs;
  size_t _last_of_first = kMergedTogether / 2;
  [[no_unique_address]] Less _less;
};

}  // namespace detail

template<typename T, typename Less>
void MergeTwo(std::span<const T> lhs, std::span<const T> rhs, T* to,
              Less less) {
  detail::TwoSides<T, Less> sides{lhs, rhs, less};
  while (sides.Left() != 0) {
    const size_t count = std::min(sides.Left(), kMergedTogether);
    sides.Take(to, count);
    to += count;
  }
}

template<typename T, typename Less>
void MergeNeighbours(std::span<T> items, size_t first, std::span<T> spare,
                     Less less) {
  constexpr size_t kBlock = kMergedTogether;
  SDB_ASSERT(spare.size() >= kLeastMergeRoom);
  const size_t n = items.size();
  const size_t blocks = n / kBlock;
  const size_t spare_blocks = spare.size() / kBlock;
  const auto block_at = [&](size_t block) {
    return block < blocks ? items.data() + block * kBlock
                          : spare.data() + (block - blocks) * kBlock;
  };
  std::vector<size_t> free;
  for (size_t i = 1; i < spare_blocks && free.size() < 8; ++i) {
    free.push_back(blocks + i);
  }
  TrackedVector<size_t> place;
  place.reserve(blocks + 1);
  detail::TwoSides<T, Less> sides{items.first(first), items.subspan(first),
                                  less};
  size_t freed_of_first = 0;
  size_t freed_of_second = (first + kBlock - 1) / kBlock;
  while (sides.Left() != 0) {
    const size_t to = free.back();
    free.pop_back();
    place.push_back(to);
    sides.Take(block_at(to), std::min(sides.Left(), kBlock));
    for (const size_t taken = first - sides.LeftInFirst();
         (freed_of_first + 1) * kBlock <= taken; ++freed_of_first) {
      free.push_back(freed_of_first);
    }
    for (const size_t taken = n - sides.LeftInSecond();
         freed_of_second < blocks && (freed_of_second + 1) * kBlock <= taken;
         ++freed_of_second) {
      free.push_back(freed_of_second);
    }
  }
  if (place.size() > blocks) {
    std::copy_n(block_at(place.back()), n % kBlock,
                items.data() + blocks * kBlock);
    place.pop_back();
  }
  constexpr size_t kMoved = ~size_t{0};
  TrackedVector<size_t> held(blocks, kMoved);
  for (size_t i = 0; i < blocks; ++i) {
    if (place[i] < blocks) {
      held[place[i]] = i;
    }
  }
  const auto fill = [&](size_t hole) {
    while (place[hole] != kMoved) {
      const size_t from = std::exchange(place[hole], kMoved);
      std::copy_n(block_at(from), kBlock, block_at(hole));
      if (from >= blocks) {
        return;
      }
      hole = from;
    }
  };
  for (size_t i = 0; i < blocks; ++i) {
    if (held[i] == kMoved) {
      fill(i);
    }
  }
  for (size_t i = 0; i < blocks; ++i) {
    if (place[i] == kMoved || place[i] == i) {
      continue;
    }
    std::copy_n(block_at(i), kBlock, spare.data());
    place[held[i]] = blocks;
    fill(i);
  }
}

}  // namespace irs::ordering
