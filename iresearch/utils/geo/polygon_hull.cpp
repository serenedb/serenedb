////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2022 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/polygon_hull.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>

namespace irs::geo {

Triangle PolygonHull::TriangleAt(uint32_t vertex) const noexcept {
  return {_areas->At(_corners.Before(vertex)), _areas->At(vertex),
          _areas->At(_corners.After(vertex))};
}

void PolygonHull::Offer(uint32_t vertex) {
  if (const auto triangle = TriangleAt(vertex); triangle.turn >= 0) {
    _corners.Offer(triangle.Area(), vertex);
  }
}

bool PolygonHull::HoldsVertex(const Corner& corner, const Range& others) {
  return TriangleAt(corner.vertex)
    .HoldsAny(
      _tree, _open, [&](uint32_t vertex) { return _areas->At(vertex); },
      [&](uint32_t vertex) {
        return _corners.IsDropped(vertex) || !others.Has(vertex) ||
               vertex == corner.before || vertex == corner.vertex ||
               vertex == corner.after;
      });
}

void PolygonHull::ReduceRing(const Run& run, double fraction,
                             const Range& others) {
  constexpr uint32_t kFewest = 3;
  auto size = run.size - 1;
  const auto target = std::ceil(fraction * size);
  _corners.Clear();
  for (auto vertex = run.first; vertex != run.first + size; ++vertex) {
    Offer(vertex);
  }
  while (size > kFewest && size >= target) {
    const auto corner = _corners.Next();
    if (!corner) {
      return;
    }
    if (HoldsVertex(*corner, others)) {
      continue;
    }
    _corners.Drop(*corner);
    --size;
    Offer(corner->before);
    Offer(corner->after);
  }
}

void PolygonHull::Compute(const PlaneShape& areas, double fraction,
                          bool is_outer, PlaneResult& result) {
  _areas = &areas;
  const auto runs = areas.Runs();
  _tree.Clear();
  _corners.Reset(areas.VertexCount());
  for (uint32_t at = 0; at != runs.size(); ++at) {
    const auto& run = runs[at];
    const auto last = run.first + run.size - 2;
    const bool grows = is_outer == (run.role == Role::Shell);
    const bool is_forward = areas.IsCounterClockwise(at) != grows;
    for (auto vertex = run.first; vertex <= last; ++vertex) {
      const auto next = vertex == last ? run.first : vertex + 1;
      _corners.Link(is_forward ? vertex : next, is_forward ? next : vertex);
    }
    _tree.Add(at, run.first, run.size - 1, /*connected=*/false, areas.Xs(),
              areas.Ys());
  }
  _tree.Finish();
  uint32_t first = 0;
  const Range all{0, areas.VertexCount()};
  const bool are_many = absl::c_count_if(runs, [](const Run& run) {
                          return run.role == Role::Shell;
                        }) > 1;
  auto& rings = result.Rings();
  ForEachPolygon(runs, [&](std::span<const Run> polygon) {
    const auto end = first + static_cast<uint32_t>(polygon.size());
    const Range own{polygon.front().first,
                    polygon.back().first + polygon.back().size};
    for (auto at = first; at != end; ++at) {
      const auto& run = runs[at];
      ReduceRing(run, fraction,
                 !is_outer  ? own
                 : are_many ? all
                            : Range{run.first, run.first + run.size});
      auto start = run.first;
      while (_corners.IsDropped(start)) {
        ++start;
      }
      auto vertex = start;
      do {
        rings.Add(areas.At(vertex), areas.ZAt(vertex));
        vertex = _corners.After(vertex);
      } while (vertex != start);
      rings.Add(areas.At(start), areas.ZAt(start));
      rings.Close({.is_ring = true, .is_hole = run.role == Role::Hole});
    }
    result.ClosePolygon(end - first);
    first = end;
    return true;
  });
}

}  // namespace irs::geo
