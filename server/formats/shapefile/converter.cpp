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

#include "server/formats/shapefile/converter.hpp"

#include <absl/algorithm/container.h>

#include <cmath>
#include <limits>

#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::shapefile {

using enum duckdb::GeometryType;
using duckdb::VertexType;

VertexType ShapeConverter::AxesOf(const Shape& shape) noexcept {
  bool has_m = false;
  for (uint32_t at = 0; shape.measures && !has_m && at != shape.point_count;
       ++at) {
    has_m = !std::isnan(PointM(shape, at));
  }
  if (shape.heights) {
    return has_m ? VertexType::XYZM : VertexType::XYZ;
  }
  return has_m ? VertexType::XYM : VertexType::XY;
}

void ShapeConverter::AddPoints(const Shape& shape, uint32_t first,
                               uint32_t count) {
  if (!shape.heights && !shape.measures) {
    const auto* points =
      reinterpret_cast<duckdb::const_data_ptr_t>(shape.points) +
      first * 2 * sizeof(double);
    _writer.Part({{points, points + sizeof(double), nullptr, nullptr},
                  2 * sizeof(double),
                  count});
    return;
  }
  _columns.Resize(count);
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();
  for (uint32_t at = 0; at != count; ++at) {
    const auto point = first + at;
    _columns.Axis(0)[at] = PointX(shape, point);
    _columns.Axis(1)[at] = PointY(shape, point);
    _columns.Axis(2)[at] = shape.heights ? PointZ(shape, point) : kNaN;
    _columns.Axis(3)[at] = shape.measures ? PointM(shape, point) : kNaN;
  }
  _writer.Part(_columns.View());
}

void ShapeConverter::AddLines(const Shape& shape, VertexType axes) {
  const bool is_multi = shape.part_count > 1;
  if (is_multi) {
    _writer.Begin({MULTILINESTRING, axes}, shape.part_count);
  }
  for (const auto& line : _rings) {
    if (!is_multi) {
      _writer.Begin({LINESTRING, axes}, 1);
    }
    AddPoints(shape, line.first, line.size);
    if (!is_multi) {
      _writer.End();
    }
  }
  if (is_multi) {
    _writer.End();
  }
}

void ShapeConverter::FindRings(const Shape& shape) {
  _rings.clear();
  for (uint32_t part = 0; part != shape.part_count; ++part) {
    const auto first = PartStart(shape, part);
    const auto end = part + 1 == shape.part_count ? shape.point_count
                                                  : PartStart(shape, part + 1);
    _rings.push_back({.first = first,
                      .size = end - first,
                      .shell = kNone,
                      .area = 0,
                      .box = geo::Box::Nothing()});
  }
}

void ShapeConverter::Measure(Ring& ring) const noexcept {
  const auto x = _xs[ring.first];
  const auto y = _ys[ring.first];
  for (auto at = ring.first; at != ring.first + ring.size; ++at) {
    ring.box.Add(geo::Point{_xs[at], _ys[at]});
  }
  for (auto at = ring.first; at + 1 != ring.first + ring.size; ++at) {
    ring.area +=
      (_xs[at] - x) * (_ys[at + 1] - y) - (_xs[at + 1] - x) * (_ys[at] - y);
  }
}

bool ShapeConverter::Holds(const Ring& outer,
                           const Ring& inner) const noexcept {
  if (!outer.box.Covers(inner.box)) {
    return false;
  }
  const geo::Edges edges{
    _xs.data() + outer.first,
    _ys.data() + outer.first,
    _xs.data() + outer.first + 1,
    _ys.data() + outer.first + 1,
    outer.size - 1,
  };
  for (auto at = inner.first; at != inner.first + inner.size; ++at) {
    const auto place = geo::Cross(edges, {_xs[at], _ys[at]});
    if (!place.on_edge) {
      return place.odd;
    }
  }
  return true;
}

void ShapeConverter::PlaceHoles() {
  const auto count = static_cast<uint32_t>(_rings.size());
  auto before = kNone;
  for (uint32_t at = 0; at != count; ++at) {
    auto& hole = _rings[at];
    if (hole.shell == at) {
      before = at;
      continue;
    }
    if (before != kNone && Holds(_rings[before], hole)) {
      hole.shell = before;
      continue;
    }
    for (uint32_t shell = 0; shell != count; ++shell) {
      const auto& ring = _rings[shell];
      const bool is_nearer =
        hole.shell == kNone ||
        std::abs(ring.area) < std::abs(_rings[hole.shell].area);
      if (ring.shell == shell && is_nearer && Holds(ring, hole)) {
        hole.shell = shell;
      }
    }
    if (hole.shell == kNone) {
      hole.shell = at;
      before = at;
    }
  }
}

void ShapeConverter::AddAreas(const Shape& shape, VertexType axes) {
  _xs.resize(shape.point_count);
  _ys.resize(shape.point_count);
  for (uint32_t at = 0; at != shape.point_count; ++at) {
    _xs[at] = PointX(shape, at);
    _ys[at] = PointY(shape, at);
  }
  _order.resize(_rings.size());
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    _order[at] = at;
    Measure(_rings[at]);
    if (_rings[at].area < 0) {
      _rings[at].shell = at;
    }
  }
  PlaceHoles();
  absl::c_sort(_order, [&](uint32_t left, uint32_t right) {
    const auto shell = _rings[left].shell;
    if (shell != _rings[right].shell) {
      return shell < _rings[right].shell;
    }
    return left != right && (left == shell || (right != shell && left < right));
  });
  uint32_t shells = 0;
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    shells += _rings[at].shell == at;
  }
  if (shells != 1) {
    _writer.Begin({MULTIPOLYGON, axes}, shells);
  }
  for (size_t at = 0; at != _order.size();) {
    const auto shell = _order[at];
    auto end = at + 1;
    while (end != _order.size() && _rings[_order[end]].shell == shell) {
      ++end;
    }
    _writer.Begin({POLYGON, axes}, static_cast<uint32_t>(end - at));
    for (; at != end; ++at) {
      const auto& ring = _rings[_order[at]];
      AddPoints(shape, ring.first, ring.size);
    }
    _writer.End();
  }
  if (shells != 1) {
    _writer.End();
  }
}

duckdb::string_t ShapeConverter::Convert(const Shape& shape) {
  const auto axes = AxesOf(shape);
  const auto type = [&] {
    switch (WithoutAxes(shape.type)) {
      case ShapeType::Point:
        return POINT;
      case ShapeType::MultiPoint:
        return MULTIPOINT;
      case ShapeType::PolyLine:
        return LINESTRING;
      default:
        return POLYGON;
    }
  }();
  FindRings(shape);
  const bool is_empty =
    shape.point_count == 0 ||
    (_rings.empty() && (type == LINESTRING || type == POLYGON));
  if (is_empty) {
    _writer.Empty({type, axes});
    return _writer.Finish();
  }
  switch (type) {
    case LINESTRING:
      AddLines(shape, axes);
      break;
    case POLYGON:
      AddAreas(shape, axes);
      break;
    default:
      _writer.Begin({type, axes}, shape.point_count);
      AddPoints(shape, 0, shape.point_count);
      _writer.End();
      break;
  }
  return _writer.Finish();
}

}  // namespace irs::shapefile
