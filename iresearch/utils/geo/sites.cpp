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

#include "iresearch/utils/geo/sites.hpp"

#include <array>
#include <cmath>
#include <utility>

#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"

namespace irs::geo {

void Sites::Read(const PlaneShape& shape, std::span<const Run> runs) {
  Clear();
  for (const auto& run : runs) {
    const auto end = run.first + run.size - (run.IsRing() ? 1 : 0);
    for (auto vertex = run.first; vertex != end; ++vertex) {
      _points.push_back(shape.At(vertex));
      _zs.push_back(shape.ZAt(vertex));
    }
  }
}

void Sites::DropNear(double tolerance) {
  constexpr uint32_t kNone = static_cast<uint32_t>(-1);
  constexpr std::array kAround{-1.0, 0.0, 1.0};
  containers::FlatHashMap<std::pair<double, double>, uint32_t> last_in_cell;
  std::vector<uint32_t> before;
  uint32_t kept = 0;
  const auto is_near = [&](const Point& point, double column, double row) {
    for (const auto dx : kAround) {
      for (const auto dy : kAround) {
        const auto* last =
          FindIn(last_in_cell, std::pair{column + dx, row + dy});
        for (auto at = last ? *last : kNone; at != kNone; at = before[at]) {
          if (SquaredGap(point, _points[at]) < tolerance * tolerance) {
            return true;
          }
        }
      }
    }
    return false;
  };
  for (size_t at = 0; at != _points.size(); ++at) {
    const auto point = _points[at];
    const auto column = std::floor(point.x / tolerance);
    const auto row = std::floor(point.y / tolerance);
    if (is_near(point, column, row)) {
      continue;
    }
    _points[kept] = point;
    _zs[kept] = _zs[at];
    auto& last = last_in_cell.try_emplace({column, row}, kNone).first->second;
    before.push_back(last);
    last = kept++;
  }
  _points.resize(kept);
  _zs.resize(kept);
}

}  // namespace irs::geo
