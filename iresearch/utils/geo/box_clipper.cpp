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

#include "iresearch/utils/geo/box_clipper.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>
#include <array>
#include <cmath>

namespace irs::geo {
namespace {

struct Cut {
  Point at;
  double z;
  double part;
};

bool Holds(const Box& box, bool holds_low_sides, const Point& point) noexcept {
  const bool is_above = holds_low_sides
                          ? point.x >= box.low.x && point.y >= box.low.y
                          : point.x > box.low.x && point.y > box.low.y;
  return is_above && point.x < box.high.x && point.y < box.high.y;
}

void AddRectangle(const Box& box, PlaneShape& shape) {
  const std::array xs{box.low.x, box.low.x, box.high.x, box.high.x, box.low.x};
  const std::array ys{box.low.y, box.high.y, box.high.y, box.low.y, box.low.y};
  shape.Begin({duckdb::GeometryType::POLYGON, duckdb::VertexType::XY}, 1);
  shape.Part({{duckdb::const_data_ptr_cast(xs.data()),
               duckdb::const_data_ptr_cast(ys.data()), nullptr, nullptr},
              sizeof(double),
              xs.size()});
  shape.End();
}

}  // namespace

void BoxClipper::ClipLines(const PlaneShape& lines, const Box& box,
                           LineSet& clipped, bool holds_low_sides) {
  const auto finish = [&] {
    if (clipped.OpenSize() > 1) {
      clipped.Close({});
    } else {
      clipped.DropOpen();
    }
  };
  for (const auto& run : lines.Runs()) {
    if (!box.Meets(run.box)) {
      continue;
    }
    for (auto edge = run.first; edge != run.first + run.size - 1; ++edge) {
      const auto from = lines.At(edge);
      const auto to = lines.At(edge + 1);
      const auto dx = to.x - from.x;
      const auto dy = to.y - from.y;
      double enters = 0;
      double leaves = 1;
      auto entry = from;
      auto exit = to;
      bool misses = false;
      const auto limit = [&](double distance, double speed, const Point& at,
                             bool holds_side) {
        if (speed == 0) {
          misses |= holds_side ? distance < 0 : distance <= 0;
          return;
        }
        const auto part = distance / speed;
        if (speed < 0) {
          if (part > enters) {
            enters = part;
            entry = at;
          }
        } else if (part < leaves) {
          leaves = part;
          exit = at;
        }
      };
      const auto on_x = [&](double x) {
        return Point{x, from.y + (x - from.x) / dx * dy};
      };
      const auto on_y = [&](double y) {
        return Point{from.x + (y - from.y) / dy * dx, y};
      };
      limit(from.x - box.low.x, -dx, dx != 0 ? on_x(box.low.x) : from,
            holds_low_sides);
      limit(box.high.x - from.x, dx, dx != 0 ? on_x(box.high.x) : from,
            /*holds_side=*/false);
      limit(from.y - box.low.y, -dy, dy != 0 ? on_y(box.low.y) : from,
            holds_low_sides);
      limit(box.high.y - from.y, dy, dy != 0 ? on_y(box.high.y) : from,
            /*holds_side=*/false);
      if (misses || !(enters < leaves)) {
        finish();
        continue;
      }
      const auto z = lines.ZAt(edge);
      const auto rise = lines.ZAt(edge + 1) - z;
      if (enters > 0) {
        finish();
      }
      clipped.AddUnlessRepeated(entry, enters > 0 ? z + enters * rise : z);
      clipped.AddUnlessRepeated(
        exit, leaves < 1 ? z + leaves * rise : lines.ZAt(edge + 1));
      if (leaves < 1) {
        finish();
      }
    }
    finish();
  }
}

void BoxClipper::ClipAreas(const PlaneShape& areas, const Box& box,
                           double grid_size, PlaneResult& result) {
  if (box.Covers(areas.Bounds())) {
    result.Add(areas, areas.Runs());
    return;
  }
  PlaneShape rectangle;
  AddRectangle(box, rectangle);
  const bool done =
    TryNodings(grid_size, areas.Bounds(), [&](const Noding& noding) {
      return _overlay.Compute(OverlayKind::Intersection, areas, &rectangle,
                              noding, /*strict=*/true, _areas);
    });
  if (!done) {
    _overlay.ClipRings(areas, box, _areas);
  }
  uint32_t ring = 0;
  for (const auto rings : _areas.RingCounts()) {
    for (const auto end = ring + rings; ring != end; ++ring) {
      const auto& line = _areas.Rings().Lines()[ring];
      result.Rings().Add(
        _areas.Rings().Xs() + line.first, _areas.Rings().Ys() + line.first,
        _areas.HasZ() ? _areas.Rings().Zs() + line.first : nullptr, line.size);
      result.Rings().Close(line.source);
    }
    result.ClosePolygon(rings);
  }
}

void BoxClipper::Clip(const ShapeLayers& shapes, const Box& box,
                      double grid_size, PlaneResult& result,
                      bool holds_low_sides) {
  result.Clear(shapes.HasZ());
  if (!shapes.Areas().IsEmpty() && box.Meets(shapes.Areas().Bounds())) {
    ClipAreas(shapes.Areas(), box, grid_size, result);
  }
  if (!shapes.Lines().IsEmpty()) {
    ClipLines(shapes.Lines(), box, result.Lines(), holds_low_sides);
  }
  const auto& points = shapes.Points();
  for (uint32_t at = 0; at != points.VertexCount(); ++at) {
    if (Holds(box, holds_low_sides, points.At(at))) {
      result.Points().Add(points.At(at), points.ZAt(at));
    }
  }
}

bool Subdivider::Halve(const ShapeLayers& shapes, uint32_t most_vertices,
                       Box& low, Box& high) noexcept {
  uint32_t vertices = 0;
  auto bounds = Box::Nothing();
  for (const auto& layer : shapes.All()) {
    vertices += layer.VertexCount();
    bounds.Add(layer.Bounds());
  }
  if (vertices <= most_vertices) {
    return false;
  }
  const auto width = bounds.high.x - bounds.low.x;
  const auto height = bounds.high.y - bounds.low.y;
  const auto axis = width > height ? &Point::x : &Point::y;
  const auto from = bounds.low.*axis;
  const auto to = bounds.high.*axis;
  const auto middle = from + (to - from) / 2;
  if (!(middle > from && middle < to)) {
    return false;
  }
  auto cut = middle;
  auto nearest = (to - from) / 4;
  for (const auto& layer : shapes.All()) {
    const auto* values = axis == &Point::x ? layer.Xs() : layer.Ys();
    for (uint32_t at = 0; at != layer.VertexCount(); ++at) {
      const auto distance = std::abs(values[at] - middle);
      if (distance < nearest) {
        nearest = distance;
        cut = values[at];
      }
    }
  }
  const auto margin = std::max(width, height);
  low = bounds.Grown(margin);
  high = low;
  low.high.*axis = cut;
  high.low.*axis = cut;
  return true;
}

}  // namespace irs::geo
