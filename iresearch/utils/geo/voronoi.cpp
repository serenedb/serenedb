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

#include "iresearch/utils/geo/voronoi.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <numeric>

namespace irs::geo {

bool Voronoi::Read(std::span<const Point> sites, const Box& frame) {
  _mesh.Build(sites);
  _frame = frame;
  _place.assign(sites.size(), kNone);
  if (_mesh.IsFlat()) {
    const auto chain = _mesh.Chain();
    for (uint32_t at = 0; at != chain.size(); ++at) {
      _place[chain[at]] = at;
    }
    return chain.size() > 1;
  }
  FindCenters();
  for (uint32_t half = 0; half != _mesh.Halves(); ++half) {
    if (const auto site = _mesh.From(half); !_mesh.IsGhostCorner(site)) {
      _place[site] = half;
    }
  }
  return true;
}

void Voronoi::FindCenters() {
  _center_of.assign(_mesh.Triangles(), kNone);
  _centers.clear();
  for (uint32_t first = 0; first != _mesh.Triangles(); ++first) {
    if (_mesh.IsGhost(first) || _center_of[first] != kNone) {
      continue;
    }
    const auto center = static_cast<uint32_t>(_centers.size());
    const auto corner = [&](uint32_t half) -> const Point& {
      return _mesh.At(_mesh.From(half));
    };
    _centers.push_back(CircleCenter(corner(3 * first), corner(3 * first + 1),
                                    corner(3 * first + 2)));
    _center_of[first] = center;
    _open.assign(1, first);
    while (!_open.empty()) {
      const auto triangle = _open.back();
      _open.pop_back();
      for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
        const auto twin = _mesh.Twin(half);
        if (!_mesh.IsGhost(twin / 3) && _center_of[twin / 3] == kNone &&
            _mesh.AreOnCircle(half)) {
          _center_of[twin / 3] = center;
          _open.push_back(twin / 3);
        }
      }
    }
  }
}

std::optional<Voronoi::Wall> Voronoi::WallBetween(uint32_t site, uint32_t other,
                                                  uint32_t right,
                                                  uint32_t left) const {
  if (right != kNone && right == left) {
    return std::nullopt;
  }
  constexpr auto kInfinity = std::numeric_limits<double>::infinity();
  const auto& near = _mesh.At(site);
  const auto& far = _mesh.At(other);
  const Point middle{std::midpoint(near.x, far.x),
                     std::midpoint(near.y, far.y)};
  const Point way{near.y - far.y, far.x - near.x};
  const auto length = way.x * way.x + way.y * way.y;
  struct Stop {
    double along;
    FrameSide side;
  };
  Stop low{-kInfinity, FrameSide::None};
  Stop high{kInfinity, FrameSide::None};
  const auto clip = [&](double from, double step, double least, double most,
                        FrameSide at_least, FrameSide at_most) {
    if (step == 0) {
      if (from < least || from > most) {
        high.along = -kInfinity;
      }
      return;
    }
    const Stop to_least{(least - from) / step, at_least};
    const Stop to_most{(most - from) / step, at_most};
    const auto& enters = step > 0 ? to_least : to_most;
    const auto& leaves = step > 0 ? to_most : to_least;
    low = enters.along > low.along ? enters : low;
    high = leaves.along < high.along ? leaves : high;
  };
  clip(middle.x, way.x, _frame.low.x, _frame.high.x, FrameSide::Left,
       FrameSide::Right);
  clip(middle.y, way.y, _frame.low.y, _frame.high.y, FrameSide::Bottom,
       FrameSide::Top);
  if (!(low.along < high.along)) {
    return std::nullopt;
  }
  const auto cut = [&](const Stop& stop) -> End {
    Point at{
      std::clamp(middle.x + stop.along * way.x, _frame.low.x, _frame.high.x),
      std::clamp(middle.y + stop.along * way.y, _frame.low.y, _frame.high.y)};
    switch (stop.side) {
      case FrameSide::Left:
        at.x = _frame.low.x;
        break;
      case FrameSide::Right:
        at.x = _frame.high.x;
        break;
      case FrameSide::Bottom:
        at.y = _frame.low.y;
        break;
      default:
        at.y = _frame.high.y;
    }
    return {at, stop.side};
  };
  const auto halfway = std::midpoint(low.along, high.along);
  const auto end = [&](uint32_t center, bool is_start) -> std::optional<End> {
    const auto clipped = cut(is_start ? low : high);
    if (center == kNone) {
      return clipped;
    }
    const auto& at = _centers[center];
    if (_frame.Covers(at)) {
      const Point inward{is_start ? way.x : -way.x, is_start ? way.y : -way.y};
      const auto side = SideOf(at);
      if (Leaves(at, inward)) {
        return std::nullopt;
      }
      return End{at, side};
    }
    const auto along =
      ((at.x - middle.x) * way.x + (at.y - middle.y) * way.y) / length;
    const bool is_beyond = is_start ? along > halfway : along < halfway;
    return is_beyond ? std::nullopt : std::optional{clipped};
  };
  const auto from = end(right, /*is_start=*/true);
  const auto to = end(left, /*is_start=*/false);
  return from && to ? std::optional{Wall{*from, *to}} : std::nullopt;
}

Voronoi::FrameSide Voronoi::SideOf(const Point& at) const noexcept {
  return at.x == _frame.high.x   ? FrameSide::Right
         : at.y == _frame.high.y ? FrameSide::Top
         : at.x == _frame.low.x  ? FrameSide::Left
         : at.y == _frame.low.y  ? FrameSide::Bottom
                                 : FrameSide::None;
}

bool Voronoi::Leaves(const Point& at, const Point& way) const noexcept {
  return (at.x == _frame.high.x && way.x > 0) ||
         (at.x == _frame.low.x && way.x < 0) ||
         (at.y == _frame.high.y && way.y > 0) ||
         (at.y == _frame.low.y && way.y < 0);
}

template<typename Wants, typename OnWall>
void Voronoi::ForEachWall(uint32_t site, Wants&& wants,
                          OnWall&& on_wall) const {
  const auto place = _place[site];
  if (place == kNone) {
    return;
  }
  if (_mesh.IsFlat()) {
    const auto chain = _mesh.Chain();
    if (place + 1 != chain.size() && wants(chain[place + 1])) {
      on_wall(WallBetween(site, chain[place + 1], kNone, kNone));
    }
    if (place != 0 && wants(chain[place - 1])) {
      on_wall(WallBetween(site, chain[place - 1], kNone, kNone));
    }
    return;
  }
  auto half = place;
  do {
    const auto other = _mesh.To(half);
    if (!_mesh.IsGhostCorner(other) && wants(other)) {
      on_wall(WallBetween(site, other, _center_of[_mesh.Twin(half) / 3],
                          _center_of[half / 3]));
    }
    half = _mesh.Twin(Triangulation::Before(half));
  } while (half != place);
}

Point Voronoi::CornerAfter(FrameSide side) const noexcept {
  switch (side) {
    case FrameSide::Bottom:
      return {_frame.high.x, _frame.low.y};
    case FrameSide::Right:
      return _frame.high;
    case FrameSide::Top:
      return {_frame.low.x, _frame.high.y};
    default:
      return _frame.low;
  }
}

void Voronoi::AddCell(uint32_t site, PlaneResult& result) {
  _ring.clear();
  const auto add = [&](const Point& point) {
    if (_ring.empty() || _ring.back() != point) {
      _ring.push_back(point);
    }
  };
  const auto go_to = [&](const End& end, FrameSide from) {
    if (from == FrameSide::None || end.side == FrameSide::None ||
        _ring.back() == end.at) {
      return;
    }
    const auto to = end.side;
    while (from != to) {
      add(CornerAfter(from));
      from = from == FrameSide::Left
               ? FrameSide::Bottom
               : static_cast<FrameSide>(static_cast<uint8_t>(from) + 1);
    }
  };
  std::optional<End> first;
  auto last = FrameSide::None;
  ForEachWall(
    site, [](uint32_t) { return true; },
    [&](const std::optional<Wall>& wall) {
      if (!wall) {
        return;
      }
      if (first) {
        go_to(wall->from, last);
      } else {
        first = wall->from;
      }
      add(wall->from.at);
      add(wall->to.at);
      last = wall->to.side;
    });
  if (_ring.empty()) {
    return;
  }
  go_to(*first, last);
  add(_ring.front());
  constexpr size_t kSmallestRing = 4;
  if (_ring.size() < kSmallestRing) {
    return;
  }
  auto& rings = result.Rings();
  for (size_t at = _ring.size(); at != 0; --at) {
    rings.Add(_ring[at - 1], 0);
  }
  rings.Close({.is_ring = true});
  result.ClosePolygon(1);
}

void Voronoi::AddCells(PlaneResult& result) {
  for (uint32_t site = 0; site != _place.size(); ++site) {
    AddCell(site, result);
  }
}

void Voronoi::AddEdges(LineSet& lines) {
  for (uint32_t site = 0; site != _place.size(); ++site) {
    ForEachWall(
      site, [&](uint32_t other) { return site < other; },
      [&](const std::optional<Wall>& wall) {
        if (wall && wall->from.at != wall->to.at) {
          lines.Add(wall->from.at, 0);
          lines.Add(wall->to.at, 0);
          lines.Close({.line = site});
        }
      });
  }
}

}  // namespace irs::geo
