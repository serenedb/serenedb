////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
/// Copyright 2021 Martin Davis
///
/// Ported from the JTS Topology Suite, licensed under the Eclipse Distribution
/// License 1.0, the text of which is in resources/licenses/jts/LICENSE
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/geo/offset_line.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <optional>
#include <utility>

#include "iresearch/utils/geo/measures.hpp"

namespace irs::geo {
namespace {

constexpr double kApart = -1;

bool IsOnCurve(const Point& from, const Point& to, const Point& curve_from,
               const Point& curve_to, double most_gap) noexcept {
  const bool is_longer =
    SquaredGap(from, to) >= SquaredGap(curve_from, curve_to);
  return is_longer ? GapToEdge(curve_from, from, to) <= most_gap &&
                       GapToEdge(curve_to, from, to) <= most_gap
                   : GapToEdge(from, curve_from, curve_to) <= most_gap &&
                       GapToEdge(to, curve_from, curve_to) <= most_gap;
}

}  // namespace

void OffsetLine::AddSections(std::span<const Point> ring,
                             std::span<const Point> curve, double most_gap) {
  const auto edges = ring.size() - 1;
  _xs.clear();
  _ys.clear();
  for (const auto& point : ring) {
    _xs.push_back(point.x);
    _ys.push_back(point.y);
  }
  _tree.Clear();
  _tree.Add(0, 0, static_cast<uint32_t>(ring.size()), /*connected=*/true,
            _xs.data(), _ys.data());
  _tree.Finish();
  _places.assign(edges, kApart);
  std::optional<uint32_t> first;
  double least = 0;
  for (size_t at = 0; at + 1 < curve.size(); ++at) {
    const auto& from = curve[at];
    const auto& to = curve[at + 1];
    auto box = Box::Of(from, to);
    box.low = {box.low.x - most_gap, box.low.y - most_gap};
    box.high = {box.high.x + most_gap, box.high.y + most_gap};
    std::optional<uint32_t> nearest;
    double own_least = 0;
    _tree.ForEachLeaf(
      _open, [&](const Box& other) { return box.Meets(other); },
      [&](const EdgeTree::Leaf& leaf) {
        for (auto edge = leaf.first; edge != leaf.first + leaf.edges; ++edge) {
          if (!box.Meets(Box::Of(ring[edge], ring[edge + 1])) ||
              !IsOnCurve(ring[edge], ring[edge + 1], from, to, most_gap)) {
            continue;
          }
          const auto place =
            static_cast<double>(at) + PartAlong(from, to, ring[edge]);
          _places[edge] = place;
          if (!nearest || place < own_least) {
            nearest = edge;
            own_least = place;
          }
        }
      });
    if (nearest && (!first || _places[*nearest] < least)) {
      least = _places[*nearest];
      first = nearest;
    }
  }
  if (!first) {
    return;
  }
  const auto next = [&](size_t at) { return at + 1 == edges ? 0 : at + 1; };
  const auto start_after = [&](size_t end) {
    auto start = end;
    do {
      const auto before = start == 0 ? edges - 1 : start - 1;
      if (_places[start] != kApart && _places[before] == kApart) {
        return start;
      }
      start = next(start);
    } while (start != end);
    return start;
  };
  const auto end_after = [&](size_t start) {
    auto end = start;
    do {
      const auto following = next(end);
      if (_places[following] == kApart) {
        return following;
      }
      end = following;
    } while (end != start && end != *first);
    return end;
  };
  size_t start = *first;
  for (size_t count = 0; count <= ring.size(); ++count) {
    const auto end = end_after(start);
    const auto size = end > start ? end - start + 1 : edges - start + end + 1;
    Section section{.points = {}, .place = _places[start]};
    for (size_t at = 0; at != size; ++at) {
      section.points.push_back(ring[(start + at) % edges]);
    }
    _sections.push_back(std::move(section));
    if (end == *first) {
      break;
    }
    start = start_after(end);
    if (start == *first) {
      break;
    }
  }
}

bool OffsetLine::Compute(std::span<const Point> line, double distance,
                         const BufferStyle& style, LineSet& result) {
  constexpr double kGapParts = 10000;
  constexpr int32_t kLeastSegments = 8;
  const auto add = [&](std::span<const Point> points) {
    for (const auto& point : points) {
      result.Add(point, 0);
    }
    result.Close({});
  };
  if (line.size() < 2) {
    return true;
  }
  if (distance == 0) {
    add(line);
    return true;
  }
  if (line.size() == 2) {
    const auto dx = line[1].x - line[0].x;
    const auto dy = line[1].y - line[0].y;
    const auto length = std::sqrt(dx * dx + dy * dy);
    const auto ux = distance * dx / length;
    const auto uy = distance * dy / length;
    add(std::array{Point{line[0].x - uy, line[0].y + ux},
                   Point{line[1].x - uy, line[1].y + ux}});
    return true;
  }
  auto own_style = style;
  own_style.quadrant_segments =
    std::max(style.quadrant_segments, kLeastSegments);
  const bool on_right = distance < 0;
  OffsetCurves curves{own_style, distance};
  curves.AlongLine(line, on_right);
  std::vector<Point> curve{curves.Curve().begin(), curves.Curve().end()};
  if (on_right) {
    absl::c_reverse(curve);
  }
  if (curve.empty()) {
    return true;
  }
  PlaneShape shape;
  _xs.clear();
  _ys.clear();
  for (const auto& point : line) {
    _xs.push_back(point.x);
    _ys.push_back(point.y);
  }
  shape.Begin({duckdb::GeometryType::LINESTRING, duckdb::VertexType::XY}, 1);
  shape.Part({{duckdb::const_data_ptr_cast(_xs.data()),
               duckdb::const_data_ptr_cast(_ys.data()), nullptr, nullptr},
              sizeof(double),
              line.size()});
  shape.End();
  if (!_buffer.Compute(shape, std::abs(distance), own_style, _area)) {
    return false;
  }
  _sections.clear();
  uint32_t ring = 0;
  uint32_t largest = 0;
  uint32_t largest_rings = 0;
  double most_area = -1;
  for (const auto rings : _area.RingCounts()) {
    const auto& shell = _area.Rings().Lines()[ring];
    const auto area =
      RingArea(PlaneResult::VerticesOf(_area.Rings(), shell.first, shell.size));
    if (area > most_area) {
      most_area = area;
      largest = ring;
      largest_rings = rings;
    }
    ring += rings;
  }
  std::vector<Point> points;
  for (auto at = largest; at != largest + largest_rings; ++at) {
    const auto& own = _area.Rings().Lines()[at];
    points.clear();
    for (auto vertex = own.first; vertex <= own.Last(); ++vertex) {
      points.push_back(_area.Rings().At(vertex));
    }
    if (on_right) {
      absl::c_reverse(points);
    }
    AddSections(points, curve, std::abs(distance) / kGapParts);
  }
  absl::c_stable_sort(_sections, [](const Section& left, const Section& right) {
    return left.place < right.place;
  });
  for (const auto& section : _sections) {
    add(section.points);
  }
  return true;
}

}  // namespace irs::geo
