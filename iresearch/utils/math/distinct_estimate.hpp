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
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/debug/assert.hpp"

namespace irs {

inline double ExpectedDistinct(double values, double draws) {
  return -values * std::expm1(-draws / values);
}

inline double DrawsForDistinct(double distinct, double values) {
  return -values * std::log1p(-distinct / values);
}

template<typename IsTooFew>
double LeastValues(double low, double high, const IsTooFew& is_too_few) {
  constexpr size_t kSteps = 48;
  for (size_t step = 0; step < kSteps; ++step) {
    const double middle = std::sqrt(low * high);
    (is_too_few(middle) ? low : high) = middle;
  }
  return high;
}

inline double ValuesForDistinct(double distinct, double draws, double most) {
  return LeastValues(distinct, most, [&](double values) {
    return ExpectedDistinct(values, draws) < distinct;
  });
}

struct DistinctSeen {
  double distinct = 0;
  double draws = 0;
};

inline double RareValues(const DistinctSeen& before, const DistinctSeen& now,
                         double most) {
  return LeastValues(now.distinct, most, [&](double values) {
    return DrawsForDistinct(now.distinct, values) * before.draws >
           DrawsForDistinct(before.distinct, values) * now.draws;
  });
}

struct TimesDrawn {
  double once = 0;
  double twice = 0;
  double thrice = 0;
};

inline double DrawsPerRareValue(const TimesDrawn& seen, double growth) {
  constexpr double kMostUneven = 0.95;
  constexpr double kDeviations = 2;
  const double again = 2 * seen.twice / seen.once;
  const double draws_if_even = std::max(1.0, again * growth);
  const double thrice = seen.thrice - kDeviations * std::sqrt(seen.thrice);
  if (thrice <= 0) {
    return draws_if_even;
  }
  const double uneven = std::min(kMostUneven, 3 * thrice / seen.twice - again);
  if (uneven <= 0) {
    return draws_if_even;
  }
  const double shape = again / uneven - 1;
  const double spread = uneven / (1 - uneven);
  const double decay = std::log1p(growth * spread);
  const double values =
    seen.once / uneven * std::pow(1 + spread, shape) *
    (shape == 0 ? decay : -std::expm1(-shape * decay) / shape);
  return std::clamp((seen.once + 2 * seen.twice) * growth / values, 1.0,
                    draws_if_even);
}

class DifferentKeys {
 public:
  static size_t SlotsFor(size_t most) {
    return std::bit_ceil(2 * std::max(most, kBucket));
  }

  DifferentKeys() = default;
  explicit DifferentKeys(std::span<uint64_t> slots) : _slots{slots} {
    SDB_ASSERT(std::has_single_bit(slots.size()) && slots.size() >= kBucket);
    absl::c_fill(_slots, kFree);
  }

  void Add(uint64_t hash) {
    if (hash == kFree) {
      _count += !std::exchange(_has_free, true);
      return;
    }
    for (auto at = hash;; at += kBucket) {
      auto* slots = _slots.data() + (at & (_slots.size() - kBucket));
      const auto bucket = simd::Load<simd::U64x4>(slots);
      const uint32_t same = simd::MoveMask(bucket == hash);
      const uint32_t usable = same | simd::MoveMask(bucket == kFree);
      if (usable != 0) [[likely]] {
        slots[std::countr_zero(usable)] = hash;
        _count += same == 0;
        return;
      }
    }
  }
  size_t Count() const { return _count; }
  std::span<const uint64_t> Take() {
    std::ranges::remove(_slots, kFree).front() = kFree;
    return _slots.first(_count);
  }

 private:
  static constexpr uint64_t kFree = 0;
  static constexpr size_t kBucket = simd::kLanes<simd::U64x4>;

  std::span<uint64_t> _slots;
  size_t _count = 0;
  bool _has_free = false;
};

class DistinctLooks {
 public:
  bool IsDue(const DistinctSeen& now) const {
    constexpr double kLeastDraws = 2048;
    return now.draws >= std::max(2 * _last.draws, kLeastDraws);
  }
  void Note(const DistinctSeen& now) {
    if (IsDue(now)) {
      _earlier = std::exchange(_before, std::exchange(_last, now));
    }
  }
  bool Compares() const { return _before.draws != 0; }
  double RareValues(const DistinctSeen& now, double most) const {
    return irs::RareValues(IsLastFar(now) ? _last : _before, now,
                           std::max(most, now.distinct));
  }
  bool FindsMoreAndMore(const DistinctSeen& now, double most) const {
    constexpr double kMostRise = 1.25;
    const auto [from, to] =
      IsLastFar(now) ? std::pair{_before, _last} : std::pair{_earlier, _before};
    return from.draws != 0 &&
           RareValues(now, most) >
             kMostRise * irs::RareValues(from, to, std::max(most, to.distinct));
  }

 private:
  bool IsLastFar(const DistinctSeen& now) const {
    return 2 * now.draws >= 3 * _last.draws;
  }

  DistinctSeen _earlier;
  DistinctSeen _before;
  DistinctSeen _last;
};

inline double PartWithinBound(double part_of_values, double rows_per_value) {
  constexpr size_t kSteps = 64;
  double within = 0;
  for (size_t step = 0; step < kSteps; ++step) {
    const double read = (static_cast<double>(step) + 0.5) / kSteps;
    const double seen = -std::expm1(rows_per_value * std::log1p(-read));
    within += std::min(1.0, part_of_values / seen);
  }
  return within / kSteps;
}

}  // namespace irs
