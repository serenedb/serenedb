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

#include "iresearch/utils/geo/snapping.hpp"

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
  SnapIndex kept;
  kept.Clear(tolerance);
  uint32_t count = 0;
  for (size_t at = 0; at != _points.size(); ++at) {
    const auto point = _points[at];
    if (const auto* const near = kept.Nearest(point);
        near && SquaredGap(*near, point) < tolerance * tolerance) {
      continue;
    }
    kept.Add(point);
    _points[count] = point;
    _zs[count] = _zs[at];
    ++count;
  }
  _points.resize(count);
  _zs.resize(count);
}

}  // namespace irs::geo
