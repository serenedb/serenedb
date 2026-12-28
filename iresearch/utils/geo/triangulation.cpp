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

#include "iresearch/utils/geo/triangulation.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/geo/expansion.hpp"
#include "iresearch/utils/geo/hilbert.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/precise.hpp"

#pragma clang fp contract(off)

namespace irs::geo {

int SideOfCircle(const Point& a, const Point& b, const Point& c,
                 const Point& point) noexcept {
  constexpr double kHalfEpsilon = std::numeric_limits<double>::epsilon() / 2;
  constexpr double kError = (10 + 96 * kHalfEpsilon) * kHalfEpsilon;
  const auto ax = a.x - point.x;
  const auto ay = a.y - point.y;
  const auto bx = b.x - point.x;
  const auto by = b.y - point.y;
  const auto cx = c.x - point.x;
  const auto cy = c.y - point.y;
  const auto a_lift = ax * ax + ay * ay;
  const auto b_lift = bx * bx + by * by;
  const auto c_lift = cx * cx + cy * cy;
  const auto turn = a_lift * (bx * cy - cx * by) +
                    b_lift * (cx * ay - ax * cy) + c_lift * (ax * by - bx * ay);
  const auto size = a_lift * (std::abs(bx * cy) + std::abs(cx * by)) +
                    b_lift * (std::abs(cx * ay) + std::abs(ax * cy)) +
                    c_lift * (std::abs(ax * by) + std::abs(bx * ay));
  if (std::abs(turn) > kError * size) [[likely]] {
    return turn > 0 ? 1 : -1;
  }
  constexpr double kSmallest = 0x1p-800;
  if (size < kSmallest) {
    return 0;
  }
  struct Way {
    Expansion<2> x;
    Expansion<2> y;
  };
  const auto way = [&point](const Point& to) {
    return Way{Expansion<2>{Precise::Difference(to.x, point.x)},
               Expansion<2>{Precise::Difference(to.y, point.y)}};
  };
  const auto lifted = [](const Way& to, const Way& left, const Way& right) {
    return (to.x * to.x + to.y * to.y) * (left.x * right.y - right.x * left.y);
  };
  const auto to_a = way(a);
  const auto to_b = way(b);
  const auto to_c = way(c);
  return (lifted(to_a, to_b, to_c) + lifted(to_b, to_c, to_a) +
          lifted(to_c, to_a, to_b))
    .Sign();
}

Point CircleCenter(const Point& a, const Point& b, const Point& c) noexcept {
  const auto bx = Precise::Difference(b.x, a.x);
  const auto by = Precise::Difference(b.y, a.y);
  const auto cx = Precise::Difference(c.x, a.x);
  const auto cy = Precise::Difference(c.y, a.y);
  const auto turn = bx * cy - by * cx;
  const auto twice = turn + turn;
  const auto b_squared = bx * bx + by * by;
  const auto c_squared = cx * cx + cy * cy;
  const auto x = (cy * b_squared - by * c_squared) / twice;
  const auto y = (bx * c_squared - cx * b_squared) / twice;
  return {(x + Precise{a.x, 0}).high, (y + Precise{a.y, 0}).high};
}

void Triangulation::Scale() {
  constexpr int kSafeExponent = 200;
  auto bounds = Box::Nothing();
  for (const auto& point : _points) {
    bounds.Add(point);
  }
  _sites = _points;
  const auto magnitude = _points.empty() ? 0 : bounds.Magnitude();
  const auto exponent = magnitude > 0 ? std::ilogb(magnitude) : 0;
  if (std::abs(exponent) <= kSafeExponent) {
    return;
  }
  _scaled.clear();
  _scaled.reserve(_points.size());
  for (const auto& point : _points) {
    _scaled.push_back(
      {std::ldexp(point.x, -exponent), std::ldexp(point.y, -exponent)});
  }
  _sites = _scaled;
}

void Triangulation::Order() {
  struct Place {
    uint32_t code;
    uint32_t vertex;
  };
  auto bounds = Box::Nothing();
  for (const auto& site : _sites) {
    bounds.Add(site);
  }
  const auto x_scale = HilbertScale(bounds.low.x, bounds.high.x);
  const auto y_scale = HilbertScale(bounds.low.y, bounds.high.y);
  const auto cell = [](double value, double low, double scale) {
    return static_cast<uint16_t>(std::min((value - low) * scale, 65535.0));
  };
  std::vector<Place> places(_sites.size());
  for (uint32_t at = 0; at != places.size(); ++at) {
    places[at] = {HilbertCode(cell(_sites[at].x, bounds.low.x, x_scale),
                              cell(_sites[at].y, bounds.low.y, y_scale)),
                  at};
  }
  absl::c_sort(places, [](const Place& left, const Place& right) {
    return left.code != right.code ? left.code < right.code
                                   : left.vertex < right.vertex;
  });
  _order.resize(places.size());
  for (size_t at = 0; at != places.size(); ++at) {
    _order[at] = places[at].vertex;
  }
}

bool Triangulation::FindFirst() {
  const auto find = [&](size_t from, auto&& is_wanted) {
    const auto found =
      std::find_if(_order.begin() + static_cast<ptrdiff_t>(from), _order.end(),
                   [&](uint32_t vertex) { return is_wanted(_sites[vertex]); });
    if (found == _order.end()) {
      return false;
    }
    std::rotate(_order.begin() + static_cast<ptrdiff_t>(from), found,
                found + 1);
    return true;
  };
  if (_order.empty()) {
    return false;
  }
  const auto a = _sites[_order[0]];
  if (!find(1, [&](const Point& point) { return point != a; })) {
    return false;
  }
  const auto b = _sites[_order[1]];
  return find(2, [&](const Point& point) { return Side(a, b, point) != 0; });
}

uint32_t Triangulation::AddTriangle(uint32_t a, uint32_t b, uint32_t c) {
  const auto half = static_cast<uint32_t>(_corners.size());
  for (const auto corner : {a, b, c}) {
    if (corner != kGhost) {
      _half_of[corner] = static_cast<uint32_t>(_corners.size());
    }
    _corners.push_back(corner);
    _twins.push_back(kNone);
  }
  return half;
}

void Triangulation::Build(std::span<const Point> points) {
  _points = points;
  Scale();
  _corners.clear();
  _twins.clear();
  _walls.clear();
  _same.resize(points.size());
  absl::c_iota(_same, 0U);
  _half_of.assign(points.size(), kNone);
  Order();
  if (!FindFirst()) {
    absl::c_sort(_order, [&](uint32_t left, uint32_t right) {
      return points[left] < points[right];
    });
    _order.erase(std::unique(_order.begin(), _order.end(),
                             [&](uint32_t left, uint32_t right) {
                               return points[left] == points[right];
                             }),
                 _order.end());
    return;
  }
  const auto a = _order[0];
  auto b = _order[1];
  auto c = _order[2];
  if (SideOf(a, b, c) < 0) {
    std::swap(b, c);
  }
  _corners.reserve(6 * points.size() + 12);
  _twins.reserve(6 * points.size() + 12);
  const auto first = AddTriangle(a, b, c);
  const auto ab = AddTriangle(b, a, kGhost);
  const auto bc = AddTriangle(c, b, kGhost);
  const auto ca = AddTriangle(a, c, kGhost);
  Link(first, ab);
  Link(first + 1, bc);
  Link(first + 2, ca);
  Link(ab + 1, ca + 2);
  Link(bc + 1, ab + 2);
  Link(ca + 1, bc + 2);
  _last = first;
  for (size_t at = 3; at != _order.size(); ++at) {
    Insert(_order[at]);
  }
}

uint32_t Triangulation::Locate(const Point& point) const noexcept {
  auto triangle = _last / 3;
  if (IsGhost(triangle)) {
    for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
      if (From(half) != kGhost && To(half) != kGhost) {
        triangle = Twin(half) / 3;
        break;
      }
    }
  }
  auto from = kNone;
  for (uint32_t steps = 0; steps != Triangles() && !IsGhost(triangle);
       ++steps) {
    auto next = kNone;
    for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
      if (half != from &&
          Side(_sites[From(half)], _sites[To(half)], point) < 0) {
        next = Twin(half);
        break;
      }
    }
    if (next == kNone) {
      return triangle;
    }
    from = next;
    triangle = next / 3;
  }
  return triangle;
}

bool Triangulation::IsAhead(uint32_t from, uint32_t to,
                            uint32_t vertex) const noexcept {
  const auto& start = _sites[from];
  const auto& end = _sites[to];
  const auto& site = _sites[vertex];
  return start.x < end.x   ? site.x > start.x
         : start.x > end.x ? site.x < start.x
         : start.y < end.y ? site.y > start.y
                           : site.y < start.y;
}

bool Triangulation::IsInCircle(uint32_t a, uint32_t b, uint32_t c,
                               uint32_t vertex) const noexcept {
  if (vertex == kGhost) {
    return a != kGhost && b != kGhost && c != kGhost && SideOf(a, b, c) == 0;
  }
  if (a == kGhost || b == kGhost || c == kGhost) {
    const auto from = a == kGhost ? b : b == kGhost ? c : a;
    const auto to = a == kGhost ? c : b == kGhost ? a : b;
    const auto side = SideOf(from, to, vertex);
    return side > 0 || (side == 0 && IsAhead(from, to, vertex) &&
                        IsAhead(to, from, vertex));
  }
  return SideOfCircle(_sites[a], _sites[b], _sites[c], _sites[vertex]) > 0;
}

void Triangulation::Flip(uint32_t half) noexcept {
  const auto twin = Twin(half);
  const auto next = Next(half);
  const auto before = Before(half);
  const auto twin_next = Next(twin);
  const auto twin_before = Before(twin);
  const auto a = _corners[half];
  const auto b = _corners[next];
  const auto c = _corners[before];
  const auto d = _corners[twin_before];
  const auto bc = Twin(next);
  const auto ad = Twin(twin_next);
  _corners[next] = d;
  _corners[twin_next] = c;
  Link(half, ad);
  Link(next, twin_next);
  Link(twin, bc);
  if (!_walls.empty()) {
    const auto twin_of = [&](uint32_t other) {
      return Wall{.areas_on_left = -_walls[other].areas_on_left,
                  .is_fixed = _walls[other].is_fixed};
    };
    _walls[half] = twin_of(ad);
    _walls[twin] = twin_of(bc);
    _walls[next] = {};
    _walls[twin_next] = {};
  }
  if (a != kGhost) {
    _half_of[a] = half;
  }
  if (b != kGhost) {
    _half_of[b] = twin;
  }
  if (c != kGhost) {
    _half_of[c] = before;
  }
  if (d != kGhost) {
    _half_of[d] = twin_before;
  }
}

void Triangulation::Legalize() {
  while (!_open.empty()) {
    const auto half = _open.back();
    _open.pop_back();
    const auto twin = Twin(half);
    const auto opposite = _corners[Before(twin)];
    if (!IsInCircle(_corners[half], _corners[Next(half)],
                    _corners[Before(half)], opposite)) {
      continue;
    }
    Flip(half);
    _open.push_back(half);
    _open.push_back(Before(twin));
  }
}

void Triangulation::Insert(uint32_t vertex) {
  const auto site = _sites[vertex];
  const auto half = 3 * Locate(site);
  for (const auto corner :
       {_corners[half], _corners[half + 1], _corners[half + 2]}) {
    if (corner != kGhost && _sites[corner] == site) {
      _same[vertex] = corner;
      return;
    }
  }
  const auto a = _corners[half];
  const auto b = _corners[half + 1];
  const auto c = _corners[half + 2];
  const auto bc = Twin(half + 1);
  const auto ca = Twin(half + 2);
  const auto second = AddTriangle(b, c, vertex);
  const auto third = AddTriangle(c, a, vertex);
  _corners[half + 2] = vertex;
  _half_of[vertex] = half + 2;
  if (a != kGhost) {
    _half_of[a] = half;
  }
  if (b != kGhost) {
    _half_of[b] = half + 1;
  }
  Link(second, bc);
  Link(third, ca);
  Link(half + 1, second + 2);
  Link(second + 1, third + 2);
  Link(third + 1, half + 2);
  _last = half;
  _open.assign({half, second, third});
  Legalize();
}

uint32_t Triangulation::FindHalf(uint32_t from, uint32_t to) const noexcept {
  const auto first = _half_of[from];
  auto half = first;
  do {
    if (To(half) == to) {
      return half;
    }
    half = Twin(Before(half));
  } while (half != first);
  return kNone;
}

void Triangulation::AddWall(uint32_t half, int32_t areas_on_left) noexcept {
  auto& wall = _walls[half];
  auto& twin = _walls[Twin(half)];
  wall.areas_on_left += areas_on_left;
  twin.areas_on_left -= areas_on_left;
  wall.is_fixed = true;
  twin.is_fixed = true;
}

bool Triangulation::Cross(uint32_t from, uint32_t to, uint32_t first,
                          uint32_t& reached) {
  _crossed.clear();
  for (auto half = first; _crossed.size() != Halves();) {
    if (_walls[half].is_fixed) {
      return false;
    }
    _crossed.push_back({From(half), To(half)});
    const auto twin = Twin(half);
    const auto corner = _corners[Before(twin)];
    if (corner == kGhost) {
      return false;
    }
    const auto side = corner == to ? 0 : SideOf(from, to, corner);
    if (side == 0) {
      reached = corner;
      return true;
    }
    half = side > 0 ? Next(twin) : Before(twin);
  }
  return false;
}

bool Triangulation::Uncross(uint32_t from, uint32_t to, uint32_t reached) {
  _added.clear();
  size_t postponed = 0;
  for (size_t at = 0; at != _crossed.size(); ++at) {
    const auto [a, b] = _crossed[at];
    const auto half = FindHalf(a, b);
    const auto c = _corners[Before(half)];
    const auto d = _corners[Before(Twin(half))];
    if (SideOf(c, d, a) * SideOf(c, d, b) >= 0) {
      if (++postponed == _crossed.size() - at) {
        return false;
      }
      _crossed.push_back({a, b});
      continue;
    }
    postponed = 0;
    Flip(half);
    const bool still_crosses = c != from && c != reached && d != from &&
                               d != reached &&
                               SideOf(from, to, c) * SideOf(from, to, d) < 0;
    (still_crosses ? _crossed : _added).push_back({d, c});
  }
  return true;
}

void Triangulation::ImproveCrossed() {
  while (!_added.empty()) {
    const auto [a, b] = _added.back();
    _added.pop_back();
    const auto half = FindHalf(a, b);
    if (half == kNone || _walls[half].is_fixed) {
      continue;
    }
    const auto c = _corners[Before(half)];
    const auto d = _corners[Before(Twin(half))];
    if (c == kGhost || d == kGhost || !IsInCircle(a, b, c, d)) {
      continue;
    }
    Flip(half);
    for (const auto& ends : {Ends{a, d}, Ends{d, b}, Ends{b, c}, Ends{c, a}}) {
      _added.push_back(ends);
    }
  }
}

bool Triangulation::FixPiece(uint32_t from, uint32_t to, int32_t areas_on_left,
                             uint32_t& reached) {
  const auto first = _half_of[from];
  auto half = first;
  do {
    const auto corner = To(half);
    const auto side = corner == to       ? 0
                      : corner == kGhost ? 1
                                         : SideOf(from, to, corner);
    if (side == 0 && (corner == to || IsAhead(from, to, corner))) {
      AddWall(half, areas_on_left);
      reached = corner;
      return true;
    }
    const auto after = _corners[Before(half)];
    if (side < 0 && after != kGhost && SideOf(from, to, after) > 0) {
      if (!Cross(from, to, Next(half), reached) ||
          !Uncross(from, to, reached)) {
        return false;
      }
      AddWall(FindHalf(from, reached), areas_on_left);
      ImproveCrossed();
      return true;
    }
    half = Twin(Before(half));
  } while (half != first);
  return false;
}

bool Triangulation::Fix(uint32_t from, uint32_t to, int32_t areas_on_left) {
  if (_walls.empty()) {
    _walls.resize(_corners.size());
  }
  from = _same[from];
  to = _same[to];
  while (from != to) {
    uint32_t reached = to;
    if (!FixPiece(from, to, areas_on_left, reached)) {
      return false;
    }
    from = reached;
  }
  return true;
}

void Triangulation::FixRing(uint32_t first, uint32_t size,
                            int32_t areas_on_left, const char* function) {
  for (uint32_t edge = 0; edge != size; ++edge) {
    const auto from = first + edge;
    const auto to = first + (edge + 1 == size ? 0 : edge + 1);
    if (!Fix(from, to, areas_on_left)) {
      ThrowCrossesItself(function, _points[from]);
    }
  }
}

void Triangulation::FindDepths(std::vector<int32_t>& depths) const {
  std::vector<uint8_t> seen(Triangles(), 0);
  std::vector<uint32_t> open;
  depths.resize(Triangles());
  for (uint32_t triangle = 0; triangle != Triangles(); ++triangle) {
    if (IsGhost(triangle)) {
      depths[triangle] = 0;
      seen[triangle] = 1;
      open.push_back(triangle);
    }
  }
  while (!open.empty()) {
    const auto triangle = open.back();
    open.pop_back();
    for (auto half = 3 * triangle; half != 3 * triangle + 3; ++half) {
      const auto next = Twin(half) / 3;
      if (seen[next] == 0) {
        seen[next] = 1;
        depths[next] =
          depths[triangle] - (_walls.empty() ? 0 : _walls[half].areas_on_left);
        open.push_back(next);
      }
    }
  }
}

}  // namespace irs::geo
