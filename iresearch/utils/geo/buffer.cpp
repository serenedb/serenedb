////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2016 Vivid Solutions
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/buffer.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <cmath>
#include <numeric>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"

namespace irs::geo {
namespace {

double SignedArea(std::span<const Point> ring) noexcept {
  double sum = 0;
  for (size_t at = 1; at + 1 < ring.size(); ++at) {
    sum += (ring[at].x - ring[0].x) * (ring[at + 1].y - ring[at - 1].y);
  }
  return sum / 2;
}

bool IsEroded(std::span<const Point> ring, double distance) noexcept {
  if (ring.size() < 4) {
    return true;
  }
  if (ring.size() == 4) {
    const auto gap = [](const Point& left, const Point& right) {
      return std::sqrt(SquaredGap(left, right));
    };
    const auto& [a, b, c] = std::tie(ring[0], ring[1], ring[2]);
    const auto ab = gap(a, b);
    const auto bc = gap(b, c);
    const auto ca = gap(c, a);
    const auto around = bc + ca + ab;
    const Point center{(bc * a.x + ca * b.x + ab * c.x) / around,
                       (bc * a.y + ca * b.y + ab * c.y) / around};
    return GapToEdge(center, a, b) < distance;
  }
  auto box = Box::Nothing();
  for (const auto& point : ring) {
    box.Add(point);
  }
  return 2 * distance >
         std::min(box.high.x - box.low.x, box.high.y - box.low.y);
}

bool MayInvert(std::span<const Point> ring, double distance,
               bool on_left) noexcept {
  const auto area = SignedArea(ring);
  if (on_left != (area > 0)) {
    return false;
  }
  double length = 0;
  auto nearest = Box::Nothing();
  std::swap(nearest.low, nearest.high);
  for (size_t at = 1; at != ring.size(); ++at) {
    const auto edge = Box::Of(ring[at - 1], ring[at]);
    nearest.low = {std::max(nearest.low.x, edge.low.x),
                   std::max(nearest.low.y, edge.low.y)};
    nearest.high = {std::min(nearest.high.x, edge.high.x),
                    std::min(nearest.high.y, edge.high.y)};
    length += std::sqrt(SquaredGap(ring[at - 1], ring[at]));
  }
  return std::abs(area) < distance * length &&
         nearest.low.x - nearest.high.x <= 2 * distance &&
         nearest.low.y - nearest.high.y <= 2 * distance;
}

template<typename CornerAt>
bool IsConvex(uint32_t corners, bool is_clockwise,
              CornerAt&& corner_at) noexcept {
  const auto corner = [&](uint32_t at) {
    return corner_at(at < corners ? at : at - corners);
  };
  const int outward = is_clockwise ? 1 : -1;
  int turns = 0;
  int heading = 0;
  for (uint32_t at = 0; at != corners; ++at) {
    const auto from = corner(at);
    const auto here = corner(at + 1);
    const auto to = corner(at + 2);
    const auto side = Side(from, here, to) * outward;
    if (side > 0 || (side == 0 && (here.x - from.x) * (to.x - here.x) +
                                      (here.y - from.y) * (to.y - here.y) <=
                                    0)) {
      return false;
    }
    if (const int east = (here.x > from.x) - (here.x < from.x); east != 0) {
      turns += heading != 0 && east != heading;
      heading = east;
    }
  }
  return turns <= 2;
}

bool IsConvexArea(const LineSet& lines, const Line& ring) noexcept {
  return IsConvex(ring.size - 1, ring.source.area_on_right > 0,
                  [&](uint32_t at) { return lines.At(ring.first + at); });
}

bool IsConvexRing(std::span<const Point> ring) noexcept {
  return IsConvex(static_cast<uint32_t>(ring.size()) - 1, SignedArea(ring) < 0,
                  [&](uint32_t at) { return ring[at]; });
}

template<typename T, typename OnRun>
void ForEachRun(std::span<const T> line, OnRun&& on_run) {
  constexpr size_t kVertices = 17;
  constexpr size_t kShared = 2;
  while (line.size() > kVertices) {
    on_run(line.first(kVertices));
    line = line.subspan(kVertices - kShared);
  }
  on_run(line);
}

}  // namespace

void Buffer::AddCurve(std::span<const Point> curve, int32_t area_on_right) {
  auto& lines = _curves.lines;
  for (const auto& point : curve) {
    lines.AddUnlessRepeated(point, 0);
  }
  if (lines.OpenSize() > 1) {
    lines.Close({.area_on_right = area_on_right, .is_ring = true});
  } else if (lines.OpenSize() == 1) {
    lines.DropLast();
  }
}

void Buffer::AddPoint(const Point& point) {
  if (_distance > 0 && std::isfinite(point.x) && std::isfinite(point.y)) {
    OffsetCurves curves{_style, _distance};
    curves.AroundPoint(point);
    AddCurve(curves.Curve(), 1);
  }
}

void Buffer::AddLine() {
  if (_line.size() == 1) {
    AddPoint(_line[0]);
    return;
  }
  const bool is_ring = _line.size() > 3 && _line.front() == _line.back();
  if (_style.side != BufferSide::Both) {
    if (_distance != 0) {
      AddLineSide(is_ring);
    }
    return;
  }
  if (_distance <= 0) {
    return;
  }
  if (!is_ring) {
    AddOpenLine();
    return;
  }
  const bool is_round = _style.join == LineJoin::Round;
  if (!_validity.IsValidRing(VerticesOf(_line))) {
    if (is_round) {
      AddFarLine(_line);
    } else {
      _line.push_back(_line[1]);
      AddStripsOnBothSides(_line);
    }
    return;
  }
  const bool has_hole = !IsEroded(_line, _distance);
  const bool turns_left = SignedArea(_line) > 0;
  if (!turns_left || has_hole) {
    AddRingSide(_distance, /*on_left=*/true, 1);
  }
  if (turns_left || has_hole) {
    AddRingSide(_distance, /*on_left=*/false, -1);
  }
  if (!has_hole && !is_round && !IsConvexRing(_line)) {
    _curves.EndElement();
    _line.push_back(_line[1]);
    AddStripsOnBothSides(_line);
  }
}

void Buffer::AddFarLine(std::span<const Point> line) {
  auto style = _style;
  style.cap = EndCap::Round;
  OffsetCurves curves{style, _distance};
  curves.AroundLine(line);
  AddCurve(curves.Curve(), 1);
}

void Buffer::AddOpenLine() {
  OffsetCurves curves{_style, _distance};
  curves.AroundLine(_line);
  if (!curves.MissesPartsAtEnds()) {
    AddCurve(curves.Curve(), 1);
    return;
  }
  constexpr double kReach = 2.1;
  const std::span<const Point> line{_line};
  const auto reach = kReach * _distance;
  const auto is_near = [&](size_t at) {
    return _style.join != LineJoin::Round ||
           GapToEdge(line.front(), line[at], line[at + 1]) <= reach ||
           GapToEdge(line.back(), line[at], line[at + 1]) <= reach;
  };
  const auto last = line.size() - 1;
  for (size_t first = 0; first != last;) {
    const bool are_near = is_near(first);
    auto end = first + 1;
    while (end != last && is_near(end) == are_near) {
      ++end;
    }
    const auto part = line.subspan(first, end + 1 - first);
    if (are_near) {
      AddStripsOnBothSides(part);
    } else {
      AddFarLine(part);
      _curves.EndElement();
    }
    first = end;
  }
}

void Buffer::AddStripsOnBothSides(std::span<const Point> line) {
  AddStrips(line, _curves);
  _reversed.assign(line.rbegin(), line.rend());
  AddStrips(_reversed, _curves);
}

void Buffer::AddStrips(std::span<const Point> line, CurveSet& into) {
  OffsetCurves{_style, std::abs(_distance)}.Keep(line, _kept);
  ForEachRun(std::span<const uint32_t>{_kept},
             [&](std::span<const uint32_t> run) {
               _path.clear();
               for (const auto at : run) {
                 _path.push_back(line[at]);
               }
               OffsetCurves curves{_style, _distance, /*is_exact=*/true};
               curves.AlongLine(_path, /*on_right=*/true);
               for (auto at = run.front(); at <= run.back(); ++at) {
                 into.lines.Add(line[at], 0);
               }
               for (const auto& point : curves.Curve()) {
                 into.lines.AddUnlessRepeated(point, 0);
               }
               into.lines.AddUnlessRepeated(line[run.front()], 0);
               into.lines.Close({.area_on_right = 1, .is_ring = true});
               into.EndElement();
             });
}

void Buffer::AddLineSide(bool is_ring) {
  if ((_style.side == BufferSide::Left) == (_distance > 0)) {
    absl::c_reverse(_line);
  }
  const auto vertices = _line.size();
  if (is_ring) {
    _line.push_back(_line[1]);
  }
  _strips.Clear();
  AddStrips(_line, _strips);
  _dissolver.UniteCurves(_strips.lines, _strips.elements, /*are_apart=*/true,
                         _side);
  _areas.Clear();
  _side.Write(_areas, PartOrder::AreasLinesPoints);
  _dissolver.KeepBeside(_areas, std::span{_line}.first(vertices), _side);
  const auto& rings = _side.Rings();
  for (const auto& ring : rings.Lines()) {
    for (auto at = ring.first; at <= ring.Last(); ++at) {
      _curves.lines.Add(rings.At(at), 0);
    }
    _curves.lines.Close({.area_on_right = 1, .is_ring = true});
  }
}

void Buffer::AddRing(bool is_hole) {
  const auto distance = std::abs(_distance);
  const bool shrinks = is_hole ? _distance > 0 : _distance < 0;
  if (shrinks && IsEroded(_line, distance)) {
    return;
  }
  if ((_distance <= 0 && _line.size() < 3 && !is_hole) ||
      (_distance == 0 && _line.size() < 4)) {
    return;
  }
  auto on_left = is_hole ? _distance < 0 : _distance >= 0;
  auto area_on_right = is_hole ? -1 : 1;
  if (_line.size() >= 4 && SignedArea(_line) > 0) {
    on_left = !on_left;
    area_on_right = -area_on_right;
  }
  AddRingSide(distance, on_left, area_on_right);
}

void Buffer::AddRingSide(double distance, bool on_left, int32_t area_on_right) {
  if (distance == 0) {
    AddCurve(_line, area_on_right);
    return;
  }
  OffsetCurves curves{_style, distance};
  if (_line.size() == 1) {
    curves.AroundPoint(_line[0]);
  } else {
    curves.BesideRing(_line, on_left, MayInvert(_line, distance, on_left));
  }
  AddCurve(curves.Curve(), area_on_right);
}

void Buffer::AddRun(const PlaneShape& shape, uint32_t at) {
  const auto& run = shape.Runs()[at];
  if (run.role == Role::Point) {
    for (auto vertex = run.first; vertex != run.first + run.size; ++vertex) {
      AddPoint(shape.At(vertex));
      _curves.EndElement();
    }
    return;
  }
  _line.clear();
  for (auto vertex = run.first; vertex != run.first + run.size; ++vertex) {
    const auto point = shape.At(vertex);
    if (std::isfinite(point.x) && std::isfinite(point.y) &&
        (_line.empty() || _line.back() != point)) {
      _line.push_back(point);
    }
  }
  if (_line.empty()) {
    return;
  }
  if (run.role == Role::Line) {
    AddLine();
  } else {
    AddRing(run.role == Role::Hole);
  }
  if (run.role == Role::Hole && !_curves.elements.empty()) {
    _curves.elements.pop_back();
  }
  _curves.EndElement();
}

void Buffer::AddRingOf(const Line& curve, PlaneResult& result) const {
  auto& rings = result.Rings();
  for (uint32_t at = 0; at != curve.size; ++at) {
    const auto step = curve.source.area_on_right > 0 ? at : curve.size - 1 - at;
    rings.Add(_curves.lines.At(curve.first + step), 0);
  }
  rings.Close({.area_on_right = 1, .is_ring = true});
  result.ClosePolygon(1);
}

void Buffer::Compute(const PlaneShape& shape, double distance,
                     const BufferStyle& style, PlaneResult& result) {
  _distance = distance;
  _style = style;
  _curves.Clear();
  _side.Clear(/*has_z=*/false);
  const auto runs = static_cast<uint32_t>(shape.Runs().size());
  for (uint32_t at = 0; at != runs; ++at) {
    AddRun(shape, at);
  }
  result.Clear(/*has_z=*/false);
  if (_curves.lines.Lines().empty()) {
    return;
  }
  const auto curves = _curves.lines.Lines();
  if (runs == 1 && !_side.IsEmpty()) {
    std::swap(result, _side);
  } else if (curves.size() == 1 && IsConvexArea(_curves.lines, curves[0])) {
    AddRingOf(curves[0], result);
  } else {
    _dissolver.UniteCurves(_curves.lines, _curves.elements,
                           /*are_apart=*/distance < 0, result);
  }
  result.OrderByEast();
}

}  // namespace irs::geo
