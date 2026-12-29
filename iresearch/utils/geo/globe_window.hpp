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

#include <s2/s2point.h>

#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/geo/globe_shape.hpp"
#include "iresearch/utils/geo/plane.hpp"
#include "iresearch/utils/geo/sphere.hpp"

namespace irs::geo {

struct GlobeCap {
  static GlobeCap Around(const GlobeShape& shape);

  S2Point center;
  double radius;
};

class GlobeFrame {
 public:
  explicit GlobeFrame(const S2Point& center) noexcept;

  double Up(const S2Point& point) const noexcept { return point.DotProd(_up); }
  Point Across(const S2Point& point) const noexcept {
    return {point.DotProd(_east), point.DotProd(_north)};
  }
  S2Point Back(double up, const Point& across) const noexcept {
    return up * _up + across.x * _east + across.y * _north;
  }

 private:
  S2Point _up;
  S2Point _east;
  S2Point _north;
};

class GlobeWindow {
 public:
  static constexpr double kReach = 85 * kRadian;

  explicit GlobeWindow(const S2Point& center) noexcept : _frame{center} {}

  template<typename Sink>
  void Draw(const GlobeShape& shape, Sink& sink) {
    const auto runs = shape.Runs();
    const bool is_mixed = MixesDimensions(runs);
    if (is_mixed) {
      sink.Begin({duckdb::GeometryType::GEOMETRYCOLLECTION, AxesOf(shape)},
                 static_cast<uint32_t>(runs.size()));
    }
    shape.ForEachPart([&](std::span<const Run> part) {
      DrawPart(shape, part);
      WritePart(shape, sink);
    });
  }

  Point DegreesAt(const Point& place) const;

 private:
  struct Step {
    Point at;
    double height;
    double turned;
    bool is_inside;
  };

  struct Part {
    uint32_t first;
    uint32_t size;
  };

  static bool MixesDimensions(std::span<const Run> runs) noexcept;

  static duckdb::VertexType AxesOf(const GlobeShape& shape) noexcept {
    return shape.HasHeights() ? duckdb::VertexType::XYZ
                              : duckdb::VertexType::XY;
  }

  bool Sees(const S2Point& point) const noexcept;
  Point PlaceOf(const S2Point& point) const noexcept;

  void DrawPart(const GlobeShape& shape, std::span<const Run> runs);
  void DrawPoints(const GlobeShape& shape, const Run& run);
  void DrawLine(const GlobeShape& shape, const Run& run);
  void DrawPolygon(const GlobeShape& shape, std::span<const Run> rings);

  void Walk(const GlobeShape& shape, const Run& run);
  double DrawRing(double huge);
  void AddFrame(double size);

  void Add(const Point& at, double height);
  void Close(uint32_t first);

  template<typename Sink>
  void WritePart(const GlobeShape& shape, Sink& sink) {
    if (_parts.empty()) {
      return;
    }
    using enum duckdb::GeometryType;
    const auto axes = AxesOf(shape);
    const auto part_of = [&](const Part& part) {
      return Vertices{{duckdb::const_data_ptr_cast(_xs.data() + part.first),
                       duckdb::const_data_ptr_cast(_ys.data() + part.first),
                       shape.HasHeights()
                         ? duckdb::const_data_ptr_cast(_zs.data() + part.first)
                         : nullptr,
                       nullptr},
                      sizeof(double),
                      part.size};
    };
    if (_role == Role::Shell) {
      sink.Begin({POLYGON, axes}, static_cast<uint32_t>(_parts.size()));
      for (const auto& part : _parts) {
        sink.Part(part_of(part));
      }
      return sink.End();
    }
    for (const auto& part : _parts) {
      const bool is_line = _role == Role::Line;
      sink.Begin({is_line ? LINESTRING : MULTIPOINT, axes},
                 is_line ? 1 : part.size);
      sink.Part(part_of(part));
      sink.End();
    }
  }

  GlobeFrame _frame;
  containers::FlatHashMap<Point, Point> _known;
  std::vector<Step> _steps;
  std::vector<Part> _parts;
  std::vector<double> _xs;
  std::vector<double> _ys;
  std::vector<double> _zs;
  Role _role = Role::Point;
};

}  // namespace irs::geo
