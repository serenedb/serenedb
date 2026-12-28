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

#include <array>
#include <cmath>
#include <cstddef>

namespace duckdb {

using DegreeParts = std::array<double, 3>;

inline DegreeParts SplitDegrees(double degrees, size_t levels, int decimals) {
  constexpr DegreeParts kPerDegree{1, 60, 3600};
  const auto scale = std::pow(10.0, decimals);
  auto rest = std::rint(std::abs(degrees) * kPerDegree[levels - 1] * scale);
  DegreeParts parts{};
  for (auto level = levels; level-- > 1;) {
    const auto whole = level == levels - 1 ? 60 * scale : 60;
    parts[level] = std::fmod(rest, whole);
    rest = std::floor(rest / whole);
  }
  parts[0] = rest;
  parts[levels - 1] /= scale;
  return parts;
}

}  // namespace duckdb
