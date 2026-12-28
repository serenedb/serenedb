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

#include "iresearch/utils/geo/polygon_triangles.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

namespace irs::geo {

void PolygonTriangles::Triangulate(const PlaneShape& shape,
                                   std::span<const Run> polygon) {
  _sites.Read(shape, polygon);
  _mesh.Build(_sites.Points());
  if (_mesh.IsFlat()) {
    return;
  }
  uint32_t first = 0;
  const auto runs = static_cast<uint32_t>(polygon.data() - shape.Runs().data());
  for (uint32_t at = 0; at != polygon.size(); ++at) {
    const auto size = polygon[at].size - 1;
    const bool is_hole = polygon[at].role == Role::Hole;
    _mesh.FixRing(first, size,
                  shape.IsCounterClockwise(runs + at) != is_hole ? 1 : -1,
                  _function);
    first += size;
  }
  _mesh.FindDepths(_depths);
}

bool Scatter::Read(const PlaneShape& areas) {
  _corners.clear();
  _areas.clear();
  double total = 0;
  _triangles.ForEach(areas, [&](uint32_t half) {
    const auto& mesh = _triangles.Mesh();
    const auto& a = mesh.At(mesh.From(half));
    const auto& b = mesh.At(mesh.From(half + 1));
    const auto& c = mesh.At(mesh.From(half + 2));
    total += (b.x - a.x) * (c.y - a.y) - (b.y - a.y) * (c.x - a.x);
    _corners.push_back({a, b, c});
    _areas.push_back(total);
  });
  return total > 0;
}

Point Scatter::Next(duckdb::RandomEngine& random) const {
  const auto picked =
    absl::c_upper_bound(_areas, random.NextRandom() * _areas.back());
  const auto at = std::min<size_t>(picked - _areas.begin(), _areas.size() - 1);
  const auto& [a, b, c] = _corners[at];
  auto along = random.NextRandom();
  auto across = random.NextRandom();
  if (along + across > 1) {
    along = 1 - along;
    across = 1 - across;
  }
  return {a.x + along * (b.x - a.x) + across * (c.x - a.x),
          a.y + along * (b.y - a.y) + across * (c.y - a.y)};
}

}  // namespace irs::geo
