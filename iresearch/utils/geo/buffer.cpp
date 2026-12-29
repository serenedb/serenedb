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

namespace irs::geo {
namespace {

double SignedArea(std::span<const Point> ring) noexcept {
  if (ring.size() < 3) {
    return 0;
  }
  double sum = 0;
  for (size_t at = 1; at + 1 < ring.size(); ++at) {
    sum += (ring[at].x - ring[0].x) * (ring[at + 1].y - ring[at - 1].y);
  }
  return sum / 2;
}

double GapToLine(const Point& point, std::span<const Point> line) noexcept {
  auto least = std::numeric_limits<double>::infinity();
  for (size_t at = 1; at < line.size(); ++at) {
    least = std::min(least, GapToEdge(point, line[at - 1], line[at]));
  }
  return least;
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

bool IsInverted(std::span<const Point> ring, double distance,
                std::span<const Point> curve) noexcept {
  constexpr size_t kLargestRing = 9;
  constexpr size_t kMostVertices = 4;
  constexpr double kNearness = 0.99;
  if (distance == 0 || ring.size() <= 3 || ring.size() >= kLargestRing ||
      curve.size() > kMostVertices * ring.size()) {
    return false;
  }
  const auto least = kNearness * distance;
  for (size_t at = 0; at + 1 < curve.size(); ++at) {
    const auto& from = curve[at];
    const auto& to = curve[at + 1];
    if (GapToLine(from, ring) > least ||
        GapToLine({(from.x + to.x) / 2, (from.y + to.y) / 2}, ring) > least) {
      return false;
    }
  }
  return true;
}

}  // namespace

void Buffer::AddCurve(std::span<const Point> curve, int32_t area_on_right) {
  if (curve.size() < 2) {
    return;
  }
  for (const auto& point : curve) {
    _curves.AddUnlessRepeated(point, 0);
  }
  if (_curves.OpenSize() < 2) {
    _curves.DropOpen();
    return;
  }
  _curves.Close({.area_on_right = area_on_right, .is_ring = true});
}

void Buffer::AddPoint(const Point& point) {
  if (_distance > 0 && std::isfinite(point.x) && std::isfinite(point.y)) {
    OffsetCurves curves{_style, _distance};
    curves.AroundPoint(point);
    AddCurve(curves.Curve(), 1);
  }
}

void Buffer::AddLine() {
  if (_distance == 0 || (_distance < 0 && !_style.is_single_sided)) {
    return;
  }
  if (_line.size() == 1) {
    OffsetCurves curves{_style, _distance};
    curves.AroundPoint(_line[0]);
    AddCurve(curves.Curve(), 1);
    return;
  }
  const bool is_ring = _line.size() > 3 && _line.front() == _line.back();
  if (!is_ring || _style.is_single_sided) {
    OffsetCurves curves{_style, _distance};
    if (_style.is_single_sided) {
      curves.BesideLine(_line, /*on_right=*/_distance < 0);
    } else {
      curves.AroundLine(_line);
    }
    AddCurve(curves.Curve(), 1);
    return;
  }
  if (!_validity.IsValidRing(VerticesOf(_line))) {
    AddTangledRing();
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
}

void Buffer::AddTangledRing() {
  auto style = _style;
  style.cap = EndCap::Round;
  if (style.join != LineJoin::Round) {
    const Point cut{std::midpoint(_line[0].x, _line[1].x),
                    std::midpoint(_line[0].y, _line[1].y)};
    _line.front() = cut;
    _line.push_back(cut);
  }
  OffsetCurves curves{style, _distance};
  curves.AroundLine(_line);
  AddCurve(curves.Curve(), 1);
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
  } else if (_line.size() == 2) {
    curves.AroundLine(_line);
  } else {
    curves.BesideRing(_line, on_left);
  }
  if (!IsInverted(_line, distance, curves.Curve())) {
    AddCurve(curves.Curve(), area_on_right);
  }
}

void Buffer::AddRun(const PlaneShape& shape, uint32_t at) {
  const auto& run = shape.Runs()[at];
  if (run.role == Role::Point) {
    for (auto vertex = run.first; vertex != run.first + run.size; ++vertex) {
      AddPoint(shape.At(vertex));
      _elements.push_back(static_cast<uint32_t>(_curves.Lines().size()));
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
  const auto lines = static_cast<uint32_t>(_curves.Lines().size());
  if (run.role == Role::Hole && !_elements.empty()) {
    _elements.back() = lines;
  } else {
    _elements.push_back(lines);
  }
}

bool Buffer::Compute(const PlaneShape& shape, double distance,
                     const BufferStyle& style, PlaneResult& result) {
  _distance = distance;
  _style = style;
  _curves.Clear(/*has_z=*/false);
  _elements.clear();
  for (uint32_t at = 0; at != shape.Runs().size(); ++at) {
    AddRun(shape, at);
  }
  result.Clear(/*has_z=*/false);
  if (_curves.Lines().empty()) {
    return true;
  }
  if (!_dissolver.UniteCurves(_curves, _elements, result)) {
    return false;
  }
  result.OrderByEast();
  return true;
}

}  // namespace irs::geo
