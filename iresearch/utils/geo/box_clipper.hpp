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
#include <deque>
#include <string_view>

#include "iresearch/utils/geo/evaluate.hpp"
#include "iresearch/utils/geo/overlay.hpp"
#include "iresearch/utils/geo/plane_result.hpp"
#include "iresearch/utils/geo/plane_shape.hpp"

namespace irs::geo {

class BoxClipper {
 public:
  void Clip(const ShapeLayers& shapes, const Box& box, double grid_size,
            PlaneResult& result, bool holds_low_sides = false);

  static void ClipLines(const PlaneShape& lines, const Box& box,
                        LineSet& clipped, bool holds_low_sides = false);

 private:
  void ClipAreas(const PlaneShape& areas, const Box& box, double grid_size,
                 PlaneResult& result);

  EdgeOverlay _overlay;
  PlaneResult _areas;
};

class Subdivider {
 public:
  explicit Subdivider(std::string_view function) noexcept
    : _function{function} {}

  template<typename OnPart>
  void Divide(const GeometryRow& row, uint32_t most_vertices, double grid_size,
              OnPart&& on_part) {
    _most_vertices = most_vertices;
    _grid_size = grid_size;
    row.Read(EachMember(0, on_part));
  }

 private:
  static constexpr uint32_t kDeepest = 50;

  struct Level {
    ShapeLayers part;
    PlaneResult half;
  };

  template<typename OnMember>
  struct MemberSink {
    void Begin(duckdb::GeometryShape shape, uint32_t parts) {
      kind = shape;
      if (shape.type == duckdb::GeometryType::POLYGON) {
        member.Clear();
        member.Begin(shape, parts);
      }
    }
    void Part(const Vertices& vertices) {
      if (kind.type == duckdb::GeometryType::POLYGON) {
        member.Part(vertices);
        return;
      }
      member.Clear();
      member.Begin(
        {duckdb::IsPointLike(kind.type) ? kind.type
                                        : duckdb::GeometryType::LINESTRING,
         kind.vertex},
        1);
      member.Part(vertices);
      on_member();
    }
    void End() {
      if (kind.type == duckdb::GeometryType::POLYGON) {
        kind = {};
        on_member();
      }
    }

    ShapeLayers& member;
    OnMember on_member;
    duckdb::GeometryShape kind;
  };

  Level& At(uint32_t depth) {
    if (_levels.size() == depth) {
      _levels.emplace_back();
    }
    return _levels[depth];
  }

  template<typename OnPart>
  auto EachMember(uint32_t depth, OnPart& on_part) {
    return MemberSink{
      At(depth).part, [&, depth] { DividePart(depth, on_part); }, {}};
  }

  template<typename OnPart>
  void DividePart(uint32_t depth, OnPart& on_part) {
    auto& [part, half] = At(depth);
    const auto& shape = part.Highest();
    shape.CheckCoordinates(_function);
    if (shape.IsEmpty()) {
      return;
    }
    Box low;
    Box high;
    if (depth == kDeepest || !Halve(shape, low, high)) {
      on_part(shape);
      return;
    }
    for (const bool is_high : {false, true}) {
      _clipper.Clip(part, is_high ? high : low, _grid_size, half,
                    /*holds_low_sides=*/is_high);
      constexpr auto kOrder = PartOrder::AreasLinesPoints;
      if (half.VertexCount() >= shape.VertexCount()) {
        auto members = EachMember(depth + 1, on_part);
        half.Write(members, kOrder);
        continue;
      }
      auto& next = At(depth + 1).part;
      next.Clear();
      half.Write(next, kOrder);
      DividePart(depth + 1, on_part);
    }
  }

  bool Halve(const PlaneShape& shape, Box& low, Box& high) const noexcept;

  std::string_view _function;
  uint32_t _most_vertices = 0;
  double _grid_size = -1;
  BoxClipper _clipper;
  std::deque<Level> _levels;
};

}  // namespace irs::geo
