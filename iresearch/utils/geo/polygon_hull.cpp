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

void PolygonHull::Offer(uint32_t vertex) {
  const auto before = _before[vertex];
  const auto after = _after[vertex];
  const auto from = _areas->At(before);
  const auto at = _areas->At(vertex);
  const auto to = _areas->At(after);
  if (Side(from, at, to) < 0) {
    return;
  }
  const auto area = std::abs((at.x - from.x) * (to.y - from.y) -
                             (at.y - from.y) * (to.x - from.x)) /
                    2;
  _queue.push_back({area, vertex, before, after});
  absl::c_push_heap(_queue);
}

bool PolygonHull::HoldsVertex(const Corner& corner, const Range& others) {
  const auto from = _areas->At(corner.before);
  const auto at = _areas->At(corner.vertex);
  const auto to = _areas->At(corner.after);
  auto box = Box::Of(from, to);
  box.Add(at);
  const auto turn = Side(from, at, to);
  const auto is_beside = [&](const Box& other, const Point& start,
                             const Point& end) {
    const auto dx = turn * (end.x - start.x);
    const auto dy = turn * (end.y - start.y);
    const auto right = (dx > 0 ? other.high.y : other.low.y) - start.y;
    const auto top = (dy > 0 ? other.low.x : other.high.x) - start.x;
    constexpr double kSlack = 1e-14;
    const auto across = dx * right;
    const auto along = dy * top;
    return across - along < -kSlack * (std::abs(across) + std::abs(along));
  };
  bool holds = false;
  _tree.ForEachLeaf(
    _open,
    [&](const Box& other) {
      return !holds && box.Meets(other) &&
             (turn == 0 ||
              !(is_beside(other, from, at) || is_beside(other, at, to) ||
                is_beside(other, to, from)));
    },
    [&](const EdgeTree::Leaf& leaf) {
      const auto vertex = leaf.run;
      if (_dropped[vertex] != 0 || !others.Has(vertex) ||
          vertex == corner.before || vertex == corner.vertex ||
          vertex == corner.after) {
        return;
      }
      const auto point = _areas->At(vertex);
      const auto [least, most] = std::minmax(
        {Side(from, at, point), Side(at, to, point), Side(to, from, point)});
      holds = holds || least * most >= 0;
    });
  return holds;
}

void PolygonHull::ReduceRing(const Run& run, double fraction,
                             const Range& others) {
  constexpr uint32_t kFewest = 3;
  auto size = run.size - 1;
  const auto target = std::ceil(fraction * size);
  _queue.clear();
  for (auto vertex = run.first; vertex != run.first + size; ++vertex) {
    Offer(vertex);
  }
  while (!_queue.empty() && size > kFewest && size >= target) {
    absl::c_pop_heap(_queue);
    const auto corner = _queue.back();
    _queue.pop_back();
    if (_before[corner.vertex] != corner.before ||
        _after[corner.vertex] != corner.after || HoldsVertex(corner, others)) {
      continue;
    }
    _dropped[corner.vertex] = 1;
    _after[corner.before] = corner.after;
    _before[corner.after] = corner.before;
    --size;
    Offer(corner.before);
    Offer(corner.after);
  }
}

void PolygonHull::Compute(const PlaneShape& areas, double fraction,
                          bool is_outer, PlaneResult& result) {
  _areas = &areas;
  const auto runs = areas.Runs();
  _tree.Clear();
  _before.resize(areas.VertexCount());
  _after.resize(areas.VertexCount());
  _dropped.assign(areas.VertexCount(), 0);
  for (uint32_t at = 0; at != runs.size(); ++at) {
    const auto& run = runs[at];
    const auto last = run.first + run.size - 2;
    const bool grows = is_outer == (run.role == Role::Shell);
    const bool is_forward = areas.IsCounterClockwise(at) != grows;
    auto& before = is_forward ? _before : _after;
    auto& after = is_forward ? _after : _before;
    for (auto vertex = run.first; vertex <= last; ++vertex) {
      before[vertex] = vertex == run.first ? last : vertex - 1;
      after[vertex] = vertex == last ? run.first : vertex + 1;
      _tree.Add(vertex, Box::Of(areas.At(vertex), areas.At(vertex)));
    }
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
      while (_dropped[start] != 0) {
        ++start;
      }
      auto vertex = start;
      do {
        rings.Add(areas.At(vertex), areas.ZAt(vertex));
        vertex = _after[vertex];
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
