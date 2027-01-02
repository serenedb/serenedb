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

#pragma once

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/geo/line_set.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"
#include "iresearch/utils/geo/shape_writer.hpp"

namespace irs::geo {

enum class Grouping : uint8_t {
  None,
  Many,
  Always,
};

enum class PartOrder : uint8_t {
  AreasLinesPoints,
  PointsLinesAreas,
  PointsAreasLines,
};

class PlaneResult {
 public:
  void Clear(bool has_z) {
    _rings.Clear(has_z);
    _lines.Clear(has_z);
    _points.Clear(has_z);
    _ring_counts.clear();
  }

  bool HasZ() const noexcept { return _rings.HasZ(); }
  void AddZ() {
    _rings.AddZ();
    _lines.AddZ();
    _points.AddZ();
  }
  bool IsEmpty() const noexcept {
    return _ring_counts.empty() && _lines.Lines().empty() &&
           _points.VertexCount() == 0;
  }
  uint32_t Count() const noexcept {
    return static_cast<uint32_t>(_ring_counts.size() + _lines.Lines().size()) +
           _points.VertexCount();
  }

  uint32_t VertexCount() const noexcept {
    return _rings.VertexCount() + _lines.VertexCount() + _points.VertexCount();
  }

  uint32_t Kinds() const noexcept {
    return uint32_t{!_ring_counts.empty()} + uint32_t{!_lines.Lines().empty()} +
           uint32_t{_points.VertexCount() != 0};
  }
  duckdb::VertexType Axes() const noexcept {
    return HasZ() ? duckdb::VertexType::XYZ : duckdb::VertexType::XY;
  }

  auto& Rings(this auto& self) noexcept { return self._rings; }
  auto& Lines(this auto& self) noexcept { return self._lines; }
  auto& Points(this auto& self) noexcept { return self._points; }

  void ClosePolygon(uint32_t rings) { _ring_counts.push_back(rings); }
  void Add(const PlaneShape& shape, std::span<const Run> runs);
  void AddPolygons(const PlaneResult& other);
  std::span<const uint32_t> RingCounts() const noexcept { return _ring_counts; }

  double Area() const noexcept;

  void OrderByEast();

  template<typename Sink>
  void WritePolygons(Sink& sink, Grouping grouping) const {
    const auto polygons = static_cast<uint32_t>(_ring_counts.size());
    const bool multi = IsMulti(grouping, polygons);
    if (multi) {
      sink.Begin({duckdb::GeometryType::MULTIPOLYGON, Axes()}, polygons);
    }
    uint32_t ring = 0;
    for (const auto rings : _ring_counts) {
      sink.Begin({duckdb::GeometryType::POLYGON, Axes()}, rings);
      for (const auto end = ring + rings; ring != end; ++ring) {
        const auto& line = _rings.Lines()[ring];
        sink.Part(VerticesOf(_rings, line.first, line.size));
      }
      sink.End();
    }
    if (multi) {
      sink.End();
    }
  }

  template<typename Sink>
  void WriteLines(Sink& sink, Grouping grouping) const {
    const auto lines = static_cast<uint32_t>(_lines.Lines().size());
    const bool multi = IsMulti(grouping, lines);
    if (multi) {
      sink.Begin({duckdb::GeometryType::MULTILINESTRING, Axes()}, lines);
    }
    for (const auto& line : _lines.Lines()) {
      if (!multi) {
        sink.Begin({duckdb::GeometryType::LINESTRING, Axes()}, 1);
      }
      sink.Part(VerticesOf(_lines, line.first, line.size));
      if (!multi) {
        sink.End();
      }
    }
    if (multi) {
      sink.End();
    }
  }

  template<typename Sink>
  void WritePoints(Sink& sink, Grouping grouping) const {
    const auto points = _points.VertexCount();
    if (IsMulti(grouping, points)) {
      sink.Begin({duckdb::GeometryType::MULTIPOINT, Axes()}, points);
      sink.Part(VerticesOf(_points, 0, points));
      sink.End();
      return;
    }
    for (uint32_t at = 0; at != points; ++at) {
      sink.Begin({duckdb::GeometryType::POINT, Axes()}, 1);
      sink.Part(VerticesOf(_points, at, 1));
      sink.End();
    }
  }

  size_t MostBytes() const noexcept {
    constexpr size_t kMostAxes = 3;
    constexpr size_t kHeader = 16;
    size_t bytes = kHeader * (_ring_counts.size() + 4);
    for (const auto* lines : {&_rings, &_lines, &_points}) {
      bytes += kMostAxes * sizeof(double) * lines->VertexCount() +
               kHeader * lines->Lines().size();
    }
    return bytes + kHeader * _points.VertexCount();
  }

  template<typename Sink>
  void Write(Sink& sink, PartOrder order) const {
    const bool mixed = Kinds() > 1;
    if (mixed) {
      sink.Begin({duckdb::GeometryType::GEOMETRYCOLLECTION, Axes()}, Count());
    }
    const auto grouping = mixed ? Grouping::None : Grouping::Many;
    switch (order) {
      case PartOrder::AreasLinesPoints:
        WritePolygons(sink, grouping);
        WriteLines(sink, grouping);
        WritePoints(sink, grouping);
        break;
      case PartOrder::PointsLinesAreas:
        WritePoints(sink, grouping);
        WriteLines(sink, grouping);
        WritePolygons(sink, grouping);
        break;
      case PartOrder::PointsAreasLines:
        WritePoints(sink, grouping);
        WritePolygons(sink, grouping);
        WriteLines(sink, grouping);
        break;
    }
    if (mixed) {
      sink.End();
    }
  }

  static Vertices VerticesOf(const LineSet& from, uint32_t first,
                             uint32_t count) noexcept {
    const auto* zs = from.Zs();
    return {{duckdb::const_data_ptr_cast(from.Xs() + first),
             duckdb::const_data_ptr_cast(from.Ys() + first),
             zs ? duckdb::const_data_ptr_cast(zs + first) : nullptr, nullptr},
            sizeof(double),
            count};
  }

 private:
  static bool IsMulti(Grouping grouping, uint32_t count) noexcept {
    return count != 0 && (grouping == Grouping::Always ||
                          (grouping == Grouping::Many && count > 1));
  }

  LineSet _rings;
  LineSet _lines;
  LineSet _points;
  std::vector<uint32_t> _ring_counts;
};

}  // namespace irs::geo
