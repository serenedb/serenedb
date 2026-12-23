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

#include <cmath>
#include <cstddef>

namespace irs {

inline double ExpectedDistinct(double values, double draws) {
  return -values * std::expm1(-draws / values);
}

inline double DrawsForDistinct(double distinct, double values) {
  return -values * std::log1p(-distinct / values);
}

inline double ValuesForDistinct(double distinct, double draws, double most) {
  constexpr size_t kSteps = 48;
  double low = distinct;
  double high = most;
  for (size_t step = 0; step < kSteps; ++step) {
    const double middle = std::sqrt(low * high);
    (ExpectedDistinct(middle, draws) < distinct ? low : high) = middle;
  }
  return high;
}

}  // namespace irs
