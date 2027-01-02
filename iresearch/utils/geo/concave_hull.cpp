////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2021-2022 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/concave_hull.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <span>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

namespace irs::geo {

void ConcaveHull::Lengths::Add(double length) noexcept {
  least = std::min(least, length);
  most = std::max(most, length);
}

double ConcaveHull::Lengths::At(double ratio) const noexcept {
  if (ratio <= 0) {
    return 0;
  }
  return ratio >= 1 ? std::numeric_limits<double>::infinity()
                    : least + ratio * (most - least);
}

double ConcaveHull::LengthOf(uint32_t half) const noexcept {
  return std::sqrt(
    SquaredGap(_mesh.At(_mesh.From(half)), _mesh.At(_mesh.To(half))));
}

double ConcaveHull::AreaOf(uint32_t triangle) const noexcept {
  const auto& a = _mesh.At(_mesh.From(3 * triangle));
  const auto& b = _mesh.At(_mesh.From(3 * triangle + 1));
  const auto& c = _mesh.At(_mesh.From(3 * triangle + 2));
  return ((b.x - a.x) * (c.y - a.y) - (b.y - a.y) * (c.x - a.x)) / 2;
}

double ConcaveHull::LongestOf(uint32_t triangle) const noexcept {
  return std::max({LengthOf(3 * triangle), LengthOf(3 * triangle + 1),
                   LengthOf(3 * triangle + 2)});
}

void ConcaveHull::Offer(uint32_t triangle) {
  uint32_t open = 0;
  auto border = Triangulation::kNone;
  for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
    if (IsRemoved(_mesh.Twin(half))) {
      ++open;
      border = half;
    }
  }
  if (open == 1 && !IsOnBorder(Triangulation::Before(border))) {
    _queue.push_back({LengthOf(border), AreaOf(triangle), triangle});
    absl::c_push_heap(_queue, IsSmaller);
  }
}

void ConcaveHull::Remove(uint32_t triangle) {
  _removed[triangle] = 1;
  for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
    _on_border[_mesh.From(half)] = 1;
  }
  for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
    if (const auto twin = _mesh.Twin(half); !IsRemoved(twin)) {
      Offer(twin / 3);
    }
  }
}

void ConcaveHull::Shrink(double target) {
  while (!_queue.empty() && _queue.front().size >= target) {
    absl::c_pop_heap(_queue, IsSmaller);
    const auto triangle = _queue.back().triangle;
    _queue.pop_back();
    const auto first = 3 * triangle;
    const auto interior =
      absl::c_count_if(std::array{first, first + 1, first + 2},
                       [&](uint32_t half) { return !IsOnBorder(half); });
    if (_removed[triangle] == 0 && interior == 1) {
      Remove(triangle);
    }
  }
}

void ConcaveHull::OpenHoles(double target) {
  const auto is_inside = [&](uint32_t triangle) {
    const auto first = 3 * triangle;
    return _removed[triangle] == 0 && !IsOnBorder(first) &&
           !IsOnBorder(first + 1) && !IsOnBorder(first + 2);
  };
  _seeds.clear();
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    if (!is_inside(triangle)) {
      continue;
    }
    if (const auto longest = LongestOf(triangle); longest >= target) {
      _seeds.push_back({longest, AreaOf(triangle), triangle});
    }
  }
  ordering::UnstableSort(std::span{_seeds},
                         [](const Candidate& left, const Candidate& right) {
                           return IsSmaller(right, left);
                         });
  for (const auto& seed : _seeds) {
    if (is_inside(seed.triangle)) {
      _queue.clear();
      Remove(seed.triangle);
      Shrink(target);
    }
  }
}

void ConcaveHull::WriteOutline(bool has_z, PlaneResult& result) {
  _outline.Clear();
  for (uint32_t half = 0; half != _mesh.Halves(); ++half) {
    if (_is_in[half / 3] != 0 && _is_in[_mesh.Twin(half) / 3] == 0) {
      _outline.AddWithAreaOnLeft(_mesh.From(half), _mesh.To(half));
    }
  }
  [[maybe_unused]] const bool is_built =
    _outline.Build(_sites.Points(), _sites.Zs(), has_z, result);
  SDB_ASSERT(is_built);
}

bool ConcaveHull::AroundPoints(const PlaneShape& shape, double ratio,
                               bool allows_holes, PlaneResult& result) {
  shape.CheckCoordinates(_function);
  _sites.Read(shape, shape.Runs());
  _mesh.Build(_sites.Points());
  if (_mesh.IsFlat()) {
    return false;
  }
  Lengths lengths{std::numeric_limits<double>::infinity(), 0};
  _removed.assign(_mesh.Triangles(), 0);
  _on_border.assign(_sites.Points().size(), 0);
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    const bool is_ghost = _mesh.IsGhost(triangle);
    _removed[triangle] = is_ghost;
    for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
      if (!is_ghost) {
        lengths.Add(LengthOf(half));
      } else if (!Triangulation::IsGhostCorner(_mesh.From(half))) {
        _on_border[_mesh.From(half)] = 1;
      }
    }
  }
  _queue.clear();
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    if (_removed[triangle] == 0) {
      Offer(triangle);
    }
  }
  const auto target = lengths.At(ratio);
  Shrink(target);
  if (allows_holes) {
    OpenHoles(target);
  }
  _is_in.resize(_removed.size());
  absl::c_transform(_removed, _is_in.begin(),
                    [](uint8_t removed) { return removed == 0; });
  WriteOutline(shape.HasZ(), result);
  return true;
}

void ConcaveHull::FixRings(const PlaneShape& areas) {
  uint32_t first = 0;
  const auto runs = areas.Runs();
  for (uint32_t at = 0; at != runs.size(); ++at) {
    const auto size = runs[at].size - 1;
    const auto weight = runs[at].role == Role::Hole ? kHole : kShell;
    _mesh.FixRing(first, size, areas.IsCounterClockwise(at) ? weight : -weight,
                  _function);
    first += size;
  }
}

bool ConcaveHull::IsLongGap(uint32_t half, double target) const noexcept {
  return !_mesh.IsFixed(half) && !IsRemoved(half) && LengthOf(half) > target;
}

void ConcaveHull::Flood(double target) {
  while (!_open.empty()) {
    const auto triangle = _open.back();
    _open.pop_back();
    for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
      if (Triangulation::IsGhostCorner(_mesh.From(half)) ||
          Triangulation::IsGhostCorner(_mesh.To(half))) {
        continue;
      }
      if (const auto twin = _mesh.Twin(half); IsLongGap(twin, target)) {
        _removed[twin / 3] = 1;
        _open.push_back(twin / 3);
      }
    }
  }
}

bool ConcaveHull::IsInsideGap(uint32_t triangle) const noexcept {
  const auto first = 3 * triangle;
  return _removed[triangle] == 0 && _depths[triangle] == 0 &&
         absl::c_all_of(
           std::array{first, first + 1, first + 2}, [&](uint32_t half) {
             return !_mesh.IsFixed(half) && !IsRemoved(_mesh.Twin(half));
           });
}

void ConcaveHull::OpenGaps(double target) {
  _seeds.clear();
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    if (!IsInsideGap(triangle)) {
      continue;
    }
    if (const auto longest = LongestOf(triangle); longest > target) {
      _seeds.push_back({longest, AreaOf(triangle), triangle});
    }
  }
  ordering::UnstableSort(std::span{_seeds},
                         [](const Candidate& left, const Candidate& right) {
                           return IsSmaller(right, left);
                         });
  for (const auto& seed : _seeds) {
    if (IsInsideGap(seed.triangle)) {
      _removed[seed.triangle] = 1;
      _open.assign(1, seed.triangle);
      Flood(target);
    }
  }
}

bool ConcaveHull::AroundAreas(const PlaneShape& areas, double ratio,
                              bool allows_holes, PlaneResult& result) {
  areas.CheckCoordinates(_function);
  _sites.Read(areas, areas.Runs());
  _mesh.Build(_sites.Points());
  if (_mesh.IsFlat()) {
    return false;
  }
  FixRings(areas);
  _mesh.FindDepths(_depths);
  Lengths lengths{std::numeric_limits<double>::infinity(), 0};
  _removed.assign(_mesh.Triangles(), 0);
  _open.clear();
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    if (_mesh.IsGhost(triangle)) {
      _removed[triangle] = 1;
      _open.push_back(triangle);
    } else if (_depths[triangle] == 0) {
      for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
        if (!_mesh.IsFixed(half)) {
          lengths.Add(LengthOf(half));
        }
      }
    }
  }
  const auto target = lengths.At(ratio);
  Flood(target);
  if (allows_holes) {
    OpenGaps(target);
  }
  bool fills = false;
  _is_in.resize(_removed.size());
  for (uint32_t triangle = 0; triangle != _mesh.Triangles(); ++triangle) {
    const auto depth = _depths[triangle];
    const bool is_gap = depth == 0 && _removed[triangle] == 0;
    _is_in[triangle] = is_gap || IsCovered(depth);
    fills = fills || is_gap;
  }
  if (!fills) {
    return false;
  }
  WriteOutline(areas.HasZ(), result);
  return true;
}

}  // namespace irs::geo
