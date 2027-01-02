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

#include "iresearch/utils/geo/plane_result.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <utility>

#include "iresearch/utils/geo/measures.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

double PlaneResult::Area() const noexcept {
  double area = 0;
  uint32_t ring = 0;
  for (const auto rings : _ring_counts) {
    for (uint32_t at = 0; at != rings; ++at, ++ring) {
      const auto& line = _rings.Lines()[ring];
      const auto own = RingArea(VerticesOf(_rings, line.first, line.size));
      area += at == 0 ? own : -own;
    }
  }
  return area;
}

void PlaneResult::OrderByEast() {
  struct Polygon {
    double east;
    uint32_t first;
    uint32_t rings;
  };
  if (_ring_counts.size() < 2) {
    return;
  }
  std::vector<Polygon> polygons;
  uint32_t ring = 0;
  for (const auto rings : _ring_counts) {
    const auto& shell = _rings.Lines()[ring];
    const auto* xs = _rings.Xs() + shell.first;
    polygons.push_back({*std::max_element(xs, xs + shell.size), ring, rings});
    ring += rings;
  }
  const auto is_before = [](const Polygon& left, const Polygon& right) {
    return left.east != right.east ? left.east > right.east
                                   : left.first < right.first;
  };
  if (absl::c_is_sorted(polygons, is_before)) {
    return;
  }
  ordering::UnstableSort(std::span{polygons}, is_before);
  LineSet ordered;
  ordered.Clear(HasZ());
  _ring_counts.clear();
  for (const auto& polygon : polygons) {
    for (auto at = polygon.first; at != polygon.first + polygon.rings; ++at) {
      const auto& line = _rings.Lines()[at];
      ordered.Add(_rings.Xs() + line.first, _rings.Ys() + line.first,
                  HasZ() ? _rings.Zs() + line.first : nullptr, line.size);
      ordered.Close(line.source);
    }
    _ring_counts.push_back(polygon.rings);
  }
  _rings = std::move(ordered);
}

void PlaneResult::AddPolygons(const PlaneResult& other) {
  _rings.Append(other._rings);
  _ring_counts.append_range(other._ring_counts);
}

void PlaneResult::Add(const PlaneShape& shape, std::span<const Run> runs) {
  uint32_t rings = 0;
  const auto close = [&] {
    if (rings != 0) {
      ClosePolygon(rings);
      rings = 0;
    }
  };
  constexpr uint32_t kSmallestRing = 4;
  bool skips_holes = false;
  for (const auto& run : runs) {
    if (run.role != Role::Hole) {
      close();
    }
    const bool is_flat = run.IsRing() && run.size < kSmallestRing;
    if (run.role == Role::Shell) {
      skips_holes = is_flat;
    }
    if (is_flat || (run.role == Role::Hole && skips_holes)) {
      continue;
    }
    auto& to =
      run.IsRing() ? _rings : (run.role == Role::Line ? _lines : _points);
    to.Add(shape.Xs() + run.first, shape.Ys() + run.first,
           shape.Zs() ? shape.Zs() + run.first : nullptr, run.size);
    if (run.role != Role::Point) {
      to.Close({});
    }
    rings += run.IsRing();
  }
  close();
}

}  // namespace irs::geo
