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
#include <vector>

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
  template<typename OnPart>
  void Divide(const ShapeLayers& shapes, uint32_t most_vertices,
              double grid_size, OnPart&& on_part) {
    Divide(shapes, most_vertices, grid_size, 0, on_part);
  }

 private:
  static constexpr uint32_t kDeepest = 50;

  template<typename OnPart>
  void Divide(const ShapeLayers& shapes, uint32_t most_vertices,
              double grid_size, uint32_t depth, OnPart& on_part) {
    if (shapes.IsEmpty()) {
      return;
    }
    Box low;
    Box high;
    if (depth == kDeepest || !Halve(shapes, most_vertices, low, high)) {
      on_part(shapes);
      return;
    }
    for (const bool is_high : {false, true}) {
      ShapeLayers part;
      _clipper.Clip(shapes, is_high ? high : low, grid_size, _result,
                    /*holds_low_sides=*/is_high);
      _result.Write(part, PartOrder::AreasLinesPoints);
      Divide(part, most_vertices, grid_size, depth + 1, on_part);
    }
  }

  static bool Halve(const ShapeLayers& shapes, uint32_t most_vertices, Box& low,
                    Box& high) noexcept;

  BoxClipper _clipper;
  PlaneResult _result;
};

}  // namespace irs::geo
