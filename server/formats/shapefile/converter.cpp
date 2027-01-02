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

#include <cmath>
#include <cstring>
#include <span>

#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/sort/unstable_sort.hpp"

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

void ShapeConverter::AddPoints(const Shape& shape, VertexType axes,
                               uint32_t first, uint32_t count) {
  const auto at = [&](const std::byte* values, size_t width) {
    return reinterpret_cast<duckdb::const_data_ptr_t>(values) + first * width;
  };
  const auto* places = at(shape.points, 2 * sizeof(double));
  const geo::Vertices flat{{places, places + sizeof(double), nullptr, nullptr},
                           2 * sizeof(double),
                           count};
  if (axes == VertexType::XY) {
    _writer.Part(flat);
    return;
  }
  _columns.Clear();
  _columns.Add(flat);
  if (duckdb::HasZ(axes)) {
    std::memcpy(_columns.Axis(2), at(shape.heights, sizeof(double)),
                count * sizeof(double));
  }
  if (duckdb::HasM(axes)) {
    auto* const measures = _columns.Axis(3);
    for (uint32_t point = 0; point != count; ++point) {
      measures[point] = PointM(shape, first + point);
    }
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
    AddPoints(shape, axes, line.first, line.size);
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
  const geo::Vertices path{_xs.data() + outer.first, _ys.data() + outer.first,
                           outer.size};
  for (auto at = inner.first; at != inner.first + inner.size; ++at) {
    const auto place = geo::CrossPath(path, {_xs[at], _ys[at]});
    if (!place.on_edge) {
      return place.odd;
    }
  }
  return true;
}

template<typename IsCandidate>
void ShapeConverter::PlantTree(IsCandidate&& is_candidate) {
  _tree.Clear();
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    if (is_candidate(_rings[at], at)) {
      _tree.Add(at, _rings[at].box);
    }
  }
  _tree.Finish();
}

template<typename IsCandidate>
uint32_t ShapeConverter::SmallestAround(const Ring& ring,
                                        IsCandidate&& is_candidate) {
  auto smallest = kNone;
  _tree.ForEachLeaf(
    _open, [&](const geo::Box& box) { return box.Covers(ring.box); },
    [&](const geo::EdgeTree::Leaf& leaf) {
      if (is_candidate(leaf.run) &&
          (smallest == kNone || IsLarger(smallest, leaf.run)) &&
          Holds(_rings[leaf.run], ring)) {
        smallest = leaf.run;
      }
    });
  return smallest;
}

bool ShapeConverter::IsLarger(uint32_t ring, uint32_t other) const noexcept {
  const auto area = std::abs(_rings[ring].area);
  const auto other_area = std::abs(_rings[other].area);
  return area > other_area || (area == other_area && ring < other);
}

void ShapeConverter::PlaceHoles() {
  bool has_tree = false;
  auto before = kNone;
  _order.clear();
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    auto& ring = _rings[at];
    if (ring.shell == at) {
      before = at;
      continue;
    }
    if (before != kNone && Holds(_rings[before], ring)) {
      ring.shell = before;
      continue;
    }
    if (!has_tree) {
      PlantTree(
        [](const Ring& other, uint32_t index) { return other.shell == index; });
      has_tree = true;
    }
    ring.shell = SmallestAround(ring, [](uint32_t) { return true; });
    if (ring.shell == kNone) {
      _order.push_back(at);
    }
  }
  if (_order.empty()) {
    return;
  }
  PlantTree([](const Ring& other, uint32_t) { return other.shell == kNone; });
  ordering::UnstableSort(std::span{_order}, [&](uint32_t ring, uint32_t other) {
    return IsLarger(ring, other);
  });
  for (const auto at : _order) {
    const auto around = SmallestAround(_rings[at], [&](uint32_t other) {
      return other != at && IsLarger(other, at);
    });
    const bool is_hole = around != kNone && _rings[around].shell == around;
    _rings[at].shell = is_hole ? around : at;
  }
}

void ShapeConverter::AddAreas(const Shape& shape, VertexType axes) {
  _xs.resize(shape.point_count);
  _ys.resize(shape.point_count);
  for (uint32_t at = 0; at != shape.point_count; ++at) {
    _xs[at] = PointX(shape, at);
    _ys[at] = PointY(shape, at);
  }
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    Measure(_rings[at]);
    if (_rings[at].area < 0) {
      _rings[at].shell = at;
    }
  }
  PlaceHoles();
  uint32_t shells = 0;
  _ends.assign(_rings.size() + 1, 0);
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    const auto shell = _rings[at].shell;
    shells += shell == at;
    ++_ends[shell + 1];
  }
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    _ends[at + 1] += _ends[at];
  }
  _order.resize(_rings.size());
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    if (_rings[at].shell == at) {
      _order[_ends[at]++] = at;
    }
  }
  for (uint32_t at = 0; at != _rings.size(); ++at) {
    if (const auto shell = _rings[at].shell; shell != at) {
      _order[_ends[shell]++] = at;
    }
  }
  if (shells != 1) {
    _writer.Begin({MULTIPOLYGON, axes}, shells);
  }
  for (uint32_t shell = 0, at = 0; shell != _rings.size(); ++shell) {
    const auto end = _ends[shell];
    if (at == end) {
      continue;
    }
    _writer.Begin({POLYGON, axes}, end - at);
    for (; at != end; ++at) {
      const auto& ring = _rings[_order[at]];
      AddPoints(shape, axes, ring.first, ring.size);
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
      AddPoints(shape, axes, 0, shape.point_count);
      _writer.End();
      break;
  }
  return _writer.Finish();
}

}  // namespace irs::shapefile
