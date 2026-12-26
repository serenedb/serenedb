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
#include <cmath>
#include <cstddef>
#include <utility>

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

class DistinctLooks {
 public:
  bool IsDue(const DistinctSeen& now) const {
    constexpr double kLeastDraws = 2048;
    return now.draws >= std::max(2 * _last.draws, kLeastDraws);
  }
  void Note(const DistinctSeen& now) {
    if (IsDue(now)) {
      _before = std::exchange(_last, now);
    }
  }
  double RareValues(const DistinctSeen& now, double most) const {
    const bool is_last_far = 2 * now.draws >= 3 * _last.draws;
    return irs::RareValues(is_last_far ? _last : _before, now,
                           std::max(most, now.distinct));
  }

 private:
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
